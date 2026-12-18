"""Execute one persisted partition attempt as an independent Ray Job driver."""
from __future__ import annotations

import argparse
import logging

from cube_split import runtime_config
from cube_split.jobs.dispatch_limits import dispatch_slot_grant, dispatch_slot_resource
from cube_split.logging_config import configure_logging, logging_context
from cube_split.partition_timing import TimingRecorder

from cube_web.services.microbatch_group_runner import GroupMemberExecution
from cube_web.services.partition_contracts import StrictPartitionRequest
from cube_web.services.partition_dataset_runner import NormalizedPartitionDatasetRunner
from cube_web.services.partition_dispatch_store import DURABLE_DISPATCH_PAYLOAD_KEY
from cube_web.services.partition_domain_store import OpenGaussPartitionDomainStore
from cube_web.services.partition_job_store import PostgresPartitionJobStore, get_partition_job_store
from cube_web.services.partition_service import PartitionService
from cube_web.services.partition_workflow import PartitionWorkflowService, _safe_dataset_error
from cube_web.services.scene_repository import OpenGaussSceneRepository

logger = logging.getLogger(__name__)


def _project_task_safely(
    scene_repository, task_id: str, status: str, result: dict | None, *, require_binding: bool = False,
) -> None:
    try:
        if require_binding:
            scene_repository.update_partition_task(task_id, status, result, require_binding=True)
        else:
            scene_repository.update_partition_task(task_id, status, result)
    except Exception:
        logger.exception("Failed to project partition task %s as %s", task_id, status)


def _execute_task(
    task_id: str, *, group_member: GroupMemberExecution | None = None,
    bound_store: PostgresPartitionJobStore | None = None,
) -> None:
    driver_timing = TimingRecorder("ray_job_driver")
    with driver_timing.phase("driver.bootstrap"):
        store = bound_store if bound_store is not None else get_partition_job_store()
        attempt = store.get_attempt(task_id)
        if attempt is None:
            raise RuntimeError(f"Partition attempt not found: {task_id}")
    durable = (attempt.get("payload") or {}).get(DURABLE_DISPATCH_PAYLOAD_KEY) is True
    with driver_timing.phase("task.start_attempt"):
        if group_member is not None:
            if not durable or group_member.task_id != task_id or bound_store is None:
                raise RuntimeError("Grouped Driver called without an exact durable task binding")
            if (dispatch_slot_grant(), dispatch_slot_resource()) != (group_member.slot_grant, group_member.slot_resource):
                raise RuntimeError("Grouped Driver runtime does not match the durable shared slot grant")
            validated_payload = group_member.start_original_attempt()
            started = validated_payload is not None
            if validated_payload is not None:
                attempt = {**attempt, "payload": validated_payload}
        else:
            if durable and (dispatch_slot_grant(), dispatch_slot_resource()) != store.get_dispatch_grant(task_id):
                raise RuntimeError("Partition Driver slot grant does not match the durable reservation")
            started = store.start_attempt(task_id)
        if not started:
            logger.info("driver.skipped reason=attempt_not_startable")
            return
    scene_repository = None
    workflow = None
    try:
        scene_repository = OpenGaussSceneRepository(runtime_config.require_postgres_dsn())
        # Projection must not prevent the actual Ray Job from executing; terminal
        # attempt state remains the source of truth if this write is unavailable.
        _project_task_safely(scene_repository, task_id, "running", None, require_binding=durable)
        payload = dict(attempt.get("payload") or {})
        payload.pop("strict_partition_request", None)
        payload.pop("dataset_partitions", None)
        payload.pop(DURABLE_DISPATCH_PAYLOAD_KEY, None)
        request = StrictPartitionRequest.model_validate(payload)
        workflow = PartitionWorkflowService(
            PartitionService(),
            store=store,
            domain_store=OpenGaussPartitionDomainStore(dsn=runtime_config.require_postgres_dsn()),
            runner=NormalizedPartitionDatasetRunner(),
        )
        with driver_timing.phase("workflow.run"):
            result = workflow.run(task_id=task_id, request=request)
    except Exception as exc:
        safe_error = _safe_dataset_error(exc)
        logger.exception("driver.failed")
        if workflow is not None:
            try:
                workflow.on_task_failed(task_id, safe_error)
            except Exception:
                logger.exception("Failed to persist partition task failure %s", task_id)
        else:
            try:
                store.fail_attempt(task_id, safe_error, manual_required=True, error_type="ray_job_driver_failed")
            except Exception:
                logger.exception("Failed to persist Ray driver failure %s", task_id)
        if scene_repository is not None and not durable:
            _project_task_safely(scene_repository, task_id, "failed", {"error": safe_error})
        raise
    result["timings"] = {
        **dict(result.get("timings") or {}),
        "job_driver": driver_timing.finish(),
    }
    try:
        workflow.on_task_succeeded(task_id, result)
    except Exception:
        logger.exception("Failed to persist partition task success %s", task_id)
    # A durable dispatcher projects terminal state from the persisted attempt
    # after remote termination, never from a raw runner result that may have lost
    # its database commit or raced against cancellation.
    if not durable:
        _project_task_safely(scene_repository, task_id, str(result.get("status") or "completed"), result)
    logger.info("driver.finished status=%s", result.get("status"))
    if result.get("status") in {"failed", "partial_failure"}:
        raise RuntimeError(f"Partition attempt completed with status {result['status']}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-id", required=True)
    args = parser.parse_args()
    configure_logging(service="cube-web-ray-driver")
    with logging_context(task_id=args.task_id, component="ray-job-driver"):
        logger.info("driver.started")
        _execute_task(args.task_id)


if __name__ == "__main__":  # pragma: no cover - exercised by Ray Jobs.
    main()
