from __future__ import annotations

import logging
from datetime import date
from math import ceil, isfinite
from pathlib import Path
from typing import Any, Callable, Iterator, Protocol
from uuid import uuid4

from cube_split import runtime_config
from cube_split.jobs.ray_partition_core import resolve_asset_source_path
from cube_split.partition.carbon import CarbonSatelliteObservation, load_observations_from_file
from grid_core.sdk import CubeEncoderSDK

from cube_web.services.http_errors import HTTPException
from cube_web.services.partition_contracts import DatasetInput, StrictPartitionRequest, validate_partition_method
from cube_web.services.partition_defaults import default_grid_level_for_resolution, resolution_metadata_from_assets
from cube_web.services.partition_job_store import PostgresPartitionJobStore
from cube_web.services.partition_microbatch import (
    VerifiedMicrobatchPrincipal,
    capture_eligible_scene,
    configured_capture,
    ensure_microbatch_schema,
)
from cube_web.services.partition_workflow import _safe_dataset_error
from cube_web.services.preview_limits import preview_max_cells
from cube_web.services.scene_contracts import (
    CarbonFootprintPreviewRequest,
    CarbonGridPreviewRequest,
    DatasetReloadBatchRequest,
    PartitionDraftCreateRequest,
    ScenePartitionRunRequest,
    reload_selection_band_unit_ids,
)
from cube_web.services.scene_repository import (
    PartitionRunClaimLost,
    PartitionRunDurableMergeUnavailable,
    PartitionRunInProgressError,
)

logger = logging.getLogger(__name__)

DEFAULT_CARBON_PREVIEW_SAMPLES = 10_000
CARBON_PREVIEW_MAX_SAMPLES_ENV = "CUBE_WEB_PREVIEW_MAX_SAMPLES"
# Keeping one engine cover call to a few hundred cells bounds the transient
# allocation for a large footprint even when the caller asks for 10k cells.
_MAX_CELLS_PER_GEOMETRY_COVER = 512


class SceneRepository(Protocol):
    def upsert_load_schema(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def list_load_batches(
        self,
        *,
        status: str | None = None,
        data_type: str | None = None,
        keyword: str | None = None,
        dataset_id: str | None = None,
        page: int = 1,
        page_size: int = 20,
        limit: int | None = None,
    ) -> dict[str, Any] | list[dict[str, Any]]: ...

    def get_load_batch(self, load_batch_id: str) -> dict[str, Any] | None: ...

    def list_load_batch_scenes(
        self,
        load_batch_id: str,
        *,
        status: str | None = None,
        data_type: str | None = None,
        dataset_id: str | None = None,
    ) -> list[dict[str, Any]]: ...

    def list_carbon_preview_sources(
        self,
        source_batch_ids: tuple[str, ...],
        scene_ids: tuple[str, ...],
    ) -> list[dict[str, Any]]: ...

    def materialize_partition_datasets(self, request: ScenePartitionRunRequest) -> tuple[DatasetInput, ...]: ...

    def create_partition_run(
        self, request: ScenePartitionRunRequest, *, requested_by: str = "system", dispatch_initial_only: bool = False,
    ) -> dict[str, Any]: ...

    def bind_partition_task(self, partition_run_id: str, task_id: str) -> None: ...

    def rebind_partition_task(
        self,
        source_task_id: str,
        task_id: str,
        *,
        band_unit_ids: tuple[str, ...] | None = None,
    ) -> str | None: ...

    def fail_partition_run(
        self, partition_run_id: str, error_message: str, *, expected_claim_token: str | None = None,
    ) -> None: ...

    def update_partition_task(self, task_id: str, status: str, result: dict[str, Any] | None = None) -> str | None: ...

    def list_partition_quality_batches(
        self,
        *,
        keyword: str | None = None,
        data_type: str | None = None,
        status: str | None = None,
        created_from: date | None = None,
        created_to: date | None = None,
        page: int = 1,
        page_size: int = 20,
        limit: int | None = None,
    ) -> dict[str, Any] | list[dict[str, Any]]: ...

    def get_partition_quality_batch(self, partition_run_id: str) -> dict[str, Any] | None: ...

    def list_partition_quality_targets(self, partition_run_id: str) -> list[dict[str, Any]]: ...

    def list_failed_quality_band_unit_ids(self, partition_run_id: str) -> list[dict[str, Any]]: ...

    def get_partition_run_task_id(self, partition_run_id: str) -> str | None: ...

    def create_partition_draft(self, *, draft_id: str, draft_name: str, data_type: str, source_batch_ids: tuple[str, ...], selection: dict[str, Any], created_by: str) -> dict[str, Any]: ...

    def create_dataset_reload_batch(self, *, load_batch_id: str, batch_name: str, source_batch_ids: tuple[str, ...], dataset_id: str, scene_ids: tuple[str, ...], selection: dict[str, Any], created_by: str) -> dict[str, Any]: ...

    def list_partition_drafts(self, *, data_type: str | None = None, limit: int = 100) -> list[dict[str, Any]]: ...

    def mark_partition_draft_submitted(self, draft_id: str, partition_run_id: str) -> dict[str, Any] | None: ...


class SceneDomainService:
    def __init__(
        self,
        repository: SceneRepository,
        workflow: Any,
        *,
        quality_requester: Callable[[str, str, Any], Any] | None = None,
    ) -> None:
        self.repository = repository
        self.workflow = workflow
        self.quality_requester = quality_requester
        add_listener = getattr(workflow, "add_task_event_listener", None)
        if add_listener is not None:
            add_listener(self._on_partition_task_event)

    def _on_partition_task_event(self, task_id: str, status: str, result: dict[str, Any] | None) -> None:
        partition_run_id = self.repository.update_partition_task(task_id, status, result)
        if partition_run_id is not None:
            return
        store = getattr(self.workflow, "store", None)
        attempt = store.get_attempt(task_id) if store is not None else None
        source_task_id = str((attempt or {}).get("source_task_id") or "")
        if source_task_id:
            self.bind_partition_retry(source_task_id, task_id)

    def bind_partition_retry(
        self,
        source_task_id: str,
        task_id: str,
        *,
        band_unit_ids: tuple[str, ...] | None = None,
    ) -> str | None:
        candidate = source_task_id
        partition_run_id = None
        visited: set[str] = set()
        while candidate and candidate not in visited and len(visited) < 100:
            visited.add(candidate)
            if band_unit_ids:
                partition_run_id = self.repository.rebind_partition_task(
                    candidate,
                    task_id,
                    band_unit_ids=band_unit_ids,
                )
            else:
                partition_run_id = self.repository.rebind_partition_task(candidate, task_id)
            if partition_run_id is not None:
                break
            attempt = self.workflow.store.get_attempt(candidate)
            candidate = str((attempt or {}).get("source_task_id") or "")
        if partition_run_id is None:
            return None
        current = self.workflow.get_task(task_id).to_dict()
        result = current.get("result") if isinstance(current.get("result"), dict) else None
        self.repository.update_partition_task(task_id, str(current.get("status") or "queued"), result)
        return partition_run_id

    def list_load_batches(
        self,
        *,
        status: str | None = None,
        data_type: str | None = None,
        keyword: str | None = None,
        dataset_id: str | None = None,
        page: int = 1,
        page_size: int = 20,
        limit: int | None = None,
    ) -> dict[str, Any]:
        if limit is not None:
            page = 1
            page_size = limit
        result = self.repository.list_load_batches(
            status=status,
            data_type=data_type,
            keyword=keyword,
            dataset_id=dataset_id,
            page=page,
            page_size=page_size,
        )
        if isinstance(result, dict):
            items = result.get("items", result.get("load_batches", []))
            return {
                **result,
                "items": items,
                "load_batches": result.get("load_batches", items),
                "total": int(result.get("total", len(items))),
                "page": int(result.get("page", page)),
                "page_size": int(result.get("page_size", page_size)),
            }
        return {
            "items": result,
            "load_batches": result,
            "total": len(result),
            "page": page,
            "page_size": page_size,
            "dataset_options": [],
        }

    def archive_load_batch(self, load_batch_id: str) -> dict[str, Any] | None:
        return self.repository.archive_load_batch(load_batch_id)

    def import_load_schema(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self.repository.upsert_load_schema(payload)

    def get_load_batch(self, load_batch_id: str) -> dict[str, Any]:
        batch = self.repository.get_load_batch(load_batch_id)
        if batch is None:
            raise HTTPException(status_code=404, detail=f"Load batch not found: {load_batch_id}")
        return batch

    def list_load_batch_scenes(
        self,
        load_batch_id: str,
        *,
        status: str | None = None,
        data_type: str | None = None,
        dataset_id: str | None = None,
    ) -> dict[str, Any]:
        batch = self.get_load_batch(load_batch_id)
        scenes = self.repository.list_load_batch_scenes(
            load_batch_id,
            status=status,
            data_type=data_type,
            dataset_id=dataset_id,
        )
        grouped: dict[str, dict[str, Any]] = {}
        for scene in scenes:
            selected_band_unit_ids = reload_selection_band_unit_ids(
                batch.get("attributes"),
                str(scene["dataset_id"]),
            )
            if selected_band_unit_ids is not None:
                scene["bands"] = [
                    band for band in scene.get("bands", [])
                    if str(band.get("band_unit_id") or "") in selected_band_unit_ids
                ]
            group_id = str(scene["dataset_id"])
            group = grouped.setdefault(
                group_id,
                {
                    "dataset_id": group_id,
                    "dataset_code": scene.get("dataset_code"),
                    "dataset_title": scene.get("dataset_title"),
                    "data_type": scene.get("data_type"),
                    "product_type": scene.get("product_type"),
                    "scenes": [],
                },
            )
            group["scenes"].append(scene)
        for group in grouped.values():
            if group.get("data_type") == "carbon":
                continue
            resolution_metadata = resolution_metadata_from_assets(group["scenes"])
            if not resolution_metadata:
                continue
            group.update(resolution_metadata)
            resolution_m = resolution_metadata["resolution_m"]
            group["suggested_grid_levels"] = {
                grid_type: default_grid_level_for_resolution(resolution_m, grid_type=grid_type)
                for grid_type in ("geohash", "mgrs", "isea4h")
            }
        return {
            "load_batch": batch,
            "datasets": list(grouped.values()),
            "scene_count": len(scenes),
        }

    def preview_carbon_footprints(self, request: CarbonFootprintPreviewRequest) -> dict[str, Any]:
        selected_scene_ids = set(request.scene_ids)
        for batch_id in request.source_batch_ids:
            self.get_load_batch(batch_id)
        sources = self.repository.list_carbon_preview_sources(request.source_batch_ids, request.scene_ids)
        available_scene_ids = {str(source.get("scene_id") or "") for source in sources}
        missing = sorted(selected_scene_ids - available_scene_ids)
        if missing:
            raise ValueError(f"carbon scenes are not eligible in source_batch_ids: {missing}")

        sample_limit = _carbon_preview_sample_limit(request.limit)
        unavailable_sources: list[dict[str, str]] = []
        seen_sources: set[tuple[str, str]] = set()
        candidates: list[dict[str, str]] = []
        for source in sources:
            scene_id = str(source["scene_id"])
            source_batch_id = str(source["load_batch_id"])
            source_uri = str(source.get("source_uri") or "").strip()
            if not source_uri:
                unavailable_sources.append({
                    "scene_id": scene_id,
                    "source_batch_id": source_batch_id,
                    "reason": "missing_source_uri",
                })
                continue
            source_key = (source_uri, str(source.get("product_type") or "xco2"))
            if source_key in seen_sources:
                continue
            seen_sources.add(source_key)
            candidates.append({
                "scene_id": scene_id,
                "source_batch_id": source_batch_id,
                "source_uri": source_uri,
                "product_type": source_key[1],
            })

        loaded_items: dict[int, list[dict[str, Any]]] = {}
        loaded_limits: dict[int, int] = {}
        failed_sources: set[int] = set()
        allocations: dict[int, int] = {}

        def load_source(index: int, read_limit: int) -> list[dict[str, Any]] | None:
            if index in failed_sources:
                return None
            if index in loaded_items and loaded_limits.get(index, 0) >= read_limit:
                return loaded_items[index]
            candidate = candidates[index]
            try:
                local_path = Path(resolve_asset_source_path(
                    candidate["source_uri"],
                    {
                        "source_cache_dir": str(
                            Path(runtime_config.env_text("CUBE_SOURCE_CACHE_DIR") or "/tmp/cube_split_source_cache")
                            / "preview"
                        )
                    },
                ))
                observations = load_observations_from_file(
                    local_path,
                    max_observations=read_limit,
                    product_type=candidate["product_type"],
                    source_uri=candidate["source_uri"],
                )
                source_items = [
                    _carbon_footprint_item(candidate["scene_id"], candidate["source_batch_id"], observation)
                    for observation in observations
                ]
            except Exception as exc:
                failed_sources.add(index)
                loaded_items.pop(index, None)
                loaded_limits.pop(index, None)
                unavailable_sources.append({
                    "scene_id": candidate["scene_id"],
                    "source_batch_id": candidate["source_batch_id"],
                    "reason": _carbon_preview_source_error_reason(exc),
                })
                return None
            loaded_items[index] = source_items
            loaded_limits[index] = read_limit
            return source_items

        # Water-fill the global sample budget across all candidate sources.
        # Every source is read up to (tentative share + 1): the extra sample is
        # the probe that keeps truncation truthful without loading whole files.
        # A source that cannot fill its tentative share releases the unused
        # part of the budget to the remaining sources.
        active = list(range(len(candidates)))
        remaining_budget = sample_limit
        while active and remaining_budget > 0:
            base, extra = divmod(remaining_budget, len(active))
            proposed = {
                index: base + (1 if position < extra else 0)
                for position, index in enumerate(active)
            }
            exhausted: list[tuple[int, list[dict[str, Any]]]] = []
            for index in active:
                source_items = load_source(index, proposed[index] + 1)
                if source_items is None:
                    exhausted.append((index, []))
                elif len(source_items) < proposed[index] + 1:
                    exhausted.append((index, source_items))
            if not exhausted:
                for index in active:
                    allocations[index] = proposed[index]
                active = []
                break
            for index, source_items in exhausted:
                allocations[index] = len(source_items)
                remaining_budget -= len(source_items)
                active.remove(index)

        # When exhausted sources consume the remaining budget exactly, the
        # untouched sources still get one probe sample so truncation stays
        # truthful (data) instead of being guessed from an empty share.
        for index in active:
            allocations.setdefault(index, 0)
            load_source(index, 1)

        truncated = any(
            len(loaded_items.get(index, [])) > allocations.get(index, 0)
            for index in range(len(candidates))
        )
        items: list[dict[str, Any]] = []
        for index in range(len(candidates)):
            item_count = allocations.get(index, 0)
            if item_count:
                items.extend(loaded_items.get(index, [])[:item_count])
        return {
            "items": items,
            "truncated": truncated,
            "unavailable_sources": unavailable_sources,
        }

    def preview_carbon_grid(self, request: CarbonGridPreviewRequest) -> dict[str, Any]:
        footprint_preview = self.preview_carbon_footprints(request)
        encoder = CubeEncoderSDK()
        cell_limit = preview_max_cells()
        if request.max_cells is not None:
            cell_limit = min(int(request.max_cells), cell_limit)
        cells: dict[tuple[str, int, str, str | None], dict[str, Any]] = {}
        covered_geometries: set[tuple[Any, ...]] = set()
        cell_shape_cache: dict[tuple[Any, ...], Any] = {}
        cell_limit_reached = False
        for item in footprint_preview["items"]:
            geometry = item["geometry"]
            geometry_key = _carbon_geometry_key(geometry)
            if geometry_key in covered_geometries:
                continue
            complete = True
            for cell in _iter_carbon_geometry_cells(
                encoder, request, geometry, cell_shape_cache=cell_shape_cache,
            ):
                key = (cell.grid_type, int(cell.grid_level), cell.space_code, cell.topology_code)
                if key in cells:
                    continue
                if len(cells) >= cell_limit:
                    cell_limit_reached = True
                    complete = False
                    break
                cells[key] = cell.model_dump(mode="json")
            if not complete:
                break
            covered_geometries.add(geometry_key)
        return {
            **footprint_preview,
            "cells": list(cells.values()),
            "cell_limit_reached": cell_limit_reached,
        }

    def submit_partition_run(
        self, request: ScenePartitionRunRequest, *, requested_by: str = "system",
        microbatch_principal: VerifiedMicrobatchPrincipal | None = None,
    ) -> dict[str, Any]:
        enable_deferred = getattr(self.workflow, "deferred_admission_enabled", None)
        durable = bool(callable(enable_deferred) and enable_deferred())
        bind_in_transaction = getattr(self.repository, "bind_initial_partition_task_in_transaction", None)
        if durable and not callable(bind_in_transaction):
            raise HTTPException(status_code=503, detail="Transactional scene binding is not configured")
        store = self.workflow.store if durable and microbatch_principal is not None else None
        capture = configured_capture() if isinstance(store, PostgresPartitionJobStore) else None
        if capture is not None and microbatch_principal is not None and microbatch_principal.realm == capture.realm():
            ensure_microbatch_schema(store)
        else:
            capture = None
        try:
            if durable:
                run = self.repository.create_partition_run(
                    request, requested_by=requested_by, dispatch_initial_only=True,
                )
            else:
                run = self.repository.create_partition_run(request, requested_by=requested_by)
        except PartitionRunDurableMergeUnavailable as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except PartitionRunInProgressError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "partition_run_in_progress",
                    "message": "同一剖分目标已有进行中的任务，请等待完成、取消或重试该记录",
                    "partition_run_id": exc.partition_run_id,
                    "status": exc.status,
                },
            ) from exc
        if not run.get("created"):
            attributes = run.get("attributes") if isinstance(run.get("attributes"), dict) else {}
            task_id = str(attributes.get("task_id") or "")
            if task_id:
                task = self.workflow.get_task(task_id).to_dict()
                return {
                    "partition_run_id": str(run.get("partition_run_id") or request.partition_run_id),
                    "source_batch_ids": list(request.source_batch_ids),
                    "task_id": task_id,
                    "status": str(task.get("status") or run.get("status") or "queued"),
                    "data_type": str(task.get("data_type") or "mixed"),
                    "operation": str(task.get("operation") or "run"),
                    "merged": False,
                    "attempt_no": max(1, int(run.get("attempt_no") or 1)),
                }
            raise HTTPException(
                status_code=409,
                detail=f"Partition run is being created: {request.partition_run_id}",
            )
        partition_run_id = str(run.get("partition_run_id") or request.partition_run_id)
        merged = bool(run.get("merged"))
        attrs = run.get("attributes") or {}
        claim_token = attrs.get("claim_token") if durable else None
        if not durable and attrs.get("durable_admission") is True:
            raise HTTPException(status_code=409, detail="This provisional request requires durable partition admission")
        if durable and (not isinstance(claim_token, str) or not claim_token):
            raise HTTPException(status_code=409, detail="Partition run has no valid binding claim")
        try:
            # A merged submission must execute under the record's own id: otherwise
            # the attempts land in a throwaway batch keyed by the client's new run id
            # and the record's execution history loses them.
            execution_request = (
                request.model_copy(update={"partition_run_id": partition_run_id})
                if partition_run_id != request.partition_run_id
                else request
            )
            datasets = self.repository.materialize_partition_datasets(execution_request)
            strict_request = build_partition_execution_request(execution_request, datasets)
            data_types = {dataset.data_type for dataset in datasets}
            submission_kwargs: dict[str, Any] = {"resubmit": True} if merged else {}
            if durable:
                def bind(cursor: Any, task_id: str) -> None:
                    bind_in_transaction(cursor, partition_run_id, task_id, expected_claim_token=claim_token)
                    if capture is not None and microbatch_principal is not None:
                        capture_eligible_scene(
                            cursor, task_id=task_id, partition_run_id=partition_run_id,
                            principal=microbatch_principal, profile=capture,
                        )

                submission_kwargs["bind_dispatch_attempt"] = bind
                submission_kwargs["requested_by"] = requested_by
            if len(data_types) > 1:
                task = self.workflow.submit_mixed(strict_request, **submission_kwargs)
            else:
                task = self.workflow.submit_strict(next(iter(data_types)), strict_request, **submission_kwargs)
            if not durable:
                self.repository.bind_partition_task(partition_run_id, task.task_id)
        except Exception as exc:
            safe_error = _safe_dataset_error(exc)
            try:
                if durable:
                    self.repository.fail_partition_run(
                        partition_run_id, safe_error, expected_claim_token=claim_token,
                    )
                else:
                    self.repository.fail_partition_run(partition_run_id, safe_error)
            except Exception:
                logger.exception("Failed to persist partition run failure %s", partition_run_id)
            if isinstance(exc, PartitionRunClaimLost):
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            raise
        if not durable:
            # Legacy Ray Jobs can start before binding. Durable tasks are already
            # bound and their only terminal projector is the dispatcher.
            try:
                current = self.workflow.get_task(task.task_id).to_dict()
            except Exception:
                current = None
            if current is not None and str(current.get("status") or "") != "queued":
                self.repository.update_partition_task(
                    task.task_id,
                    str(current.get("status") or "queued"),
                    current.get("result") if isinstance(current.get("result"), dict) else None,
                )
        task_value = task.to_dict()
        return {
            "partition_run_id": partition_run_id,
            "source_batch_ids": list(request.source_batch_ids),
            "task_id": task_value["task_id"],
            "status": task_value["status"],
            "data_type": task_value["data_type"],
            "operation": task_value["operation"],
            "merged": merged,
            "attempt_no": max(1, int(run.get("attempt_no") or 1)),
        }

    def list_partition_quality_batches(
        self,
        *,
        keyword: str | None = None,
        data_type: str | None = None,
        status: str | None = None,
        created_from: date | None = None,
        created_to: date | None = None,
        page: int = 1,
        page_size: int = 20,
        limit: int | None = None,
    ) -> dict[str, Any]:
        if limit is not None:
            page = 1
            page_size = limit
        if created_from and created_to and created_from > created_to:
            raise HTTPException(status_code=422, detail="创建时间范围无效：开始日期不能晚于结束日期")
        result = self.repository.list_partition_quality_batches(
            keyword=keyword,
            data_type=data_type,
            status=status,
            created_from=created_from,
            created_to=created_to,
            page=page,
            page_size=page_size,
        )
        if isinstance(result, dict):
            items = result.get("items", [])
            return {
                **result,
                "items": items,
                "total": int(result.get("total", len(items))),
                "page": int(result.get("page", page)),
                "page_size": int(result.get("page_size", page_size)),
            }
        return {
            "items": result,
            "total": len(result),
            "page": page,
            "page_size": page_size,
        }

    def get_partition_quality_batch(self, partition_run_id: str) -> dict[str, Any]:
        batch = self.repository.get_partition_quality_batch(partition_run_id)
        if batch is None:
            raise HTTPException(status_code=404, detail=f"Partition run not found: {partition_run_id}")
        return batch

    def request_partition_quality(self, partition_run_id: str, actor: Any) -> dict[str, Any]:
        if self.quality_requester is None:
            raise HTTPException(status_code=503, detail="partition quality is not configured")
        targets = self.repository.list_partition_quality_targets(partition_run_id)
        if not targets:
            raise HTTPException(status_code=409, detail="partition batch has no completed band units awaiting quality")
        runs = [
            self.quality_requester(str(target["dataset_id"]), str(target["output_version"]), actor)
            for target in targets
        ]
        return {"partition_run_id": partition_run_id, "quality_runs": runs}

    def retry_failed_partition(self, partition_run_id: str) -> dict[str, Any]:
        """Retry failed partition or quality-failed units in the original batch."""
        task_id = self.repository.get_partition_run_task_id(partition_run_id)
        if not task_id:
            raise HTTPException(status_code=409, detail="partition batch has no retryable task")
        quality_failed = self.repository.list_failed_quality_band_unit_ids(partition_run_id)
        retry_band_unit_ids: dict[str, set[str]] = {}
        for item in quality_failed:
            retry_band_unit_ids.setdefault(str(item["dataset_id"]), set()).add(str(item["band_unit_id"]))
        enabled = getattr(self.workflow, "deferred_admission_enabled", None)
        if callable(enabled) and enabled():
            inner = getattr(self.repository, "rebind_failed_dispatch_attempt_in_transaction", None)
            if inner is None or retry_band_unit_ids:
                raise HTTPException(status_code=409, detail="Quality retry is not enabled for durable dispatch")

            def bind(cursor: Any, new_task_id: str) -> None:
                inner(cursor, partition_run_id, task_id, new_task_id)

            try:
                return self.workflow.retry_task(task_id, bind_dispatch_retry=bind).to_dict()
            except PartitionRunClaimLost as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc

        task = self.workflow.retry_task(
            task_id,
            retry_band_unit_ids=retry_band_unit_ids or None,
            retry_strategy="quality_failed_units" if retry_band_unit_ids else None,
        )
        self.bind_partition_retry(
            task_id,
            task.task_id,
            band_unit_ids=tuple(sorted({band for bands in retry_band_unit_ids.values() for band in bands})) or None,
        )
        return task.to_dict()

    def cancel_partition_run(self, partition_run_id: str) -> dict[str, Any]:
        """Force-stop the task bound to a partition run."""
        task_id = self.repository.get_partition_run_task_id(partition_run_id)
        if not task_id:
            raise HTTPException(status_code=409, detail="partition batch has no cancellable task")
        force_cancel = getattr(self.workflow, "force_cancel_task", None)
        task = (force_cancel or self.workflow.cancel_task)(task_id)
        task_value = task.to_dict() if hasattr(task, "to_dict") else dict(task)
        return {"partition_run_id": partition_run_id, **task_value}

    def create_partition_draft(self, payload: PartitionDraftCreateRequest, actor: Any) -> dict[str, Any]:
        draft_id = f"partition-draft-{uuid4().hex[:12]}"
        request = ScenePartitionRunRequest.model_validate({
            "partition_run_id": draft_id,
            "source_batch_ids": payload.source_batch_ids,
            "selection_source": "dataset",
            "datasets": [
                {
                    "dataset_id": item.get("dataset_id"),
                    "scene_ids": [scene.get("scene_id") for scene in item.get("scenes", [])],
                    "band_unit_ids": item.get("band_unit_ids"),
                    "partition": item.get("partition"),
                }
                for item in payload.datasets
            ],
        })
        resolved = self.repository.materialize_partition_datasets(request)
        if {dataset.data_type for dataset in resolved} != {payload.data_type}:
            raise ValueError("draft data_type must match every selected dataset")
        return self.repository.create_partition_draft(
            draft_id=draft_id,
            draft_name=payload.draft_name.strip(),
            data_type=payload.data_type,
            source_batch_ids=payload.source_batch_ids,
            selection={"datasets": [dict(item) for item in payload.datasets]},
            created_by=str(getattr(actor, "username", actor) or "system"),
        )

    def create_dataset_reload_batch(self, payload: DatasetReloadBatchRequest, actor: Any) -> dict[str, Any]:
        if len(payload.datasets) != 1:
            raise ValueError("dataset reload must contain exactly one dataset selection")
        selection = dict(payload.datasets[0])
        dataset_id = str(selection.get("dataset_id") or "").strip()
        scene_ids = tuple(str(scene.get("scene_id") or "").strip() for scene in selection.get("scenes", ()))
        band_unit_ids = selection.get("band_unit_ids")
        if not dataset_id or not scene_ids or any(not scene_id for scene_id in scene_ids):
            raise ValueError("dataset reload requires one dataset and one or more scenes")
        if not isinstance(band_unit_ids, (list, tuple)) or not band_unit_ids or any(not str(value).strip() for value in band_unit_ids):
            raise ValueError("dataset reload requires one or more selected band units")
        request = ScenePartitionRunRequest.model_validate({
            "partition_run_id": f"reload-validation-{uuid4().hex[:12]}",
            "source_batch_ids": payload.source_batch_ids,
            "selection_source": "dataset",
            "datasets": [{
                "dataset_id": dataset_id,
                "scene_ids": scene_ids,
                "band_unit_ids": selection.get("band_unit_ids"),
                "partition": selection.get("partition"),
            }],
        })
        resolved = self.repository.materialize_partition_datasets(request)
        if {dataset.data_type for dataset in resolved} != {payload.data_type}:
            raise ValueError("reload data_type must match the selected dataset")
        load_batch_id = f"dataset-reload-{uuid4().hex[:12]}"
        formal_selection = {
            **selection,
            "selection_id": f"{load_batch_id}:{dataset_id}",
            "source_batch_id": load_batch_id,
            "selection_source": "dataset_reload",
            "grid_config_locked": True,
            "scenes": [
                {**dict(scene), "source_batch_ids": [load_batch_id], "load_batch_id": load_batch_id}
                for scene in selection.get("scenes", ())
            ],
        }
        batch = self.repository.create_dataset_reload_batch(
            load_batch_id=load_batch_id,
            batch_name=payload.draft_name.strip(),
            source_batch_ids=payload.source_batch_ids,
            dataset_id=dataset_id,
            scene_ids=scene_ids,
            selection={"datasets": [formal_selection]},
            created_by=str(getattr(actor, "username", actor) or "system"),
        )
        return {**batch, "selection": {"datasets": [formal_selection]}}

    def list_partition_drafts(self, *, data_type: str | None = None, limit: int = 100) -> dict[str, Any]:
        items = self.repository.list_partition_drafts(data_type=data_type, limit=limit)
        return {"items": items, "total": len(items)}

    def mark_partition_draft_submitted(self, draft_id: str, partition_run_id: str) -> dict[str, Any]:
        draft = self.repository.mark_partition_draft_submitted(draft_id, partition_run_id)
        if draft is None:
            raise HTTPException(status_code=404, detail=f"Pending partition draft not found: {draft_id}")
        return draft


def _carbon_preview_sample_limit(requested: int | None) -> int:
    configured = DEFAULT_CARBON_PREVIEW_SAMPLES
    raw = runtime_config.env_text(CARBON_PREVIEW_MAX_SAMPLES_ENV, "")
    if raw:
        try:
            parsed = int(raw)
        except (TypeError, ValueError):
            parsed = 0
        if parsed > 0:
            configured = parsed
    if requested is None:
        return configured
    return min(int(requested), configured)


def _freeze_geometry_coordinates(value: Any) -> Any:
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_geometry_coordinates(item) for item in value)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return value


def _carbon_geometry_key(geometry: dict[str, Any]) -> tuple[Any, ...]:
    return (str(geometry.get("type") or ""), _freeze_geometry_coordinates(geometry.get("coordinates")))


def _shapely_geometry(geometry: dict[str, Any]) -> Any | None:
    try:
        from shapely.geometry import shape
    except ImportError:
        return None
    try:
        return shape(geometry)
    except Exception:
        return None


def _cell_bbox_dimensions(cell: Any) -> tuple[float, float] | None:
    bbox = getattr(cell, "bbox", None)
    if not bbox or len(bbox) < 4:
        return None
    try:
        width = abs(float(bbox[2]) - float(bbox[0]))
        height = abs(float(bbox[3]) - float(bbox[1]))
    except (TypeError, ValueError):
        return None
    if width <= 0.0 or height <= 0.0:
        return None
    return width, height


def _locate_polygon_representative_cell(encoder: Any, request: CarbonGridPreviewRequest, polygon: Any) -> Any | None:
    try:
        point = polygon.representative_point()
        return encoder.locate(
            grid_type=request.grid_type,
            requested_grid_level=request.requested_grid_level,
            point=[float(point.x), float(point.y)],
        )
    except Exception:
        return None


def _polygon_inside_cell(
    polygon: Any,
    cell: Any,
    cell_shape_cache: dict[tuple[Any, ...], Any] | None = None,
) -> bool:
    bbox = getattr(cell, "bbox", None)
    if not bbox or len(bbox) < 4:
        return False
    min_lon, min_lat, max_lon, max_lat = (float(value) for value in polygon.bounds)
    try:
        if not (
            float(bbox[0]) <= min_lon
            and max_lon <= float(bbox[2])
            and float(bbox[1]) <= min_lat
            and max_lat <= float(bbox[3])
        ):
            return False
    except (TypeError, ValueError):
        return False
    cell_geometry = getattr(cell, "geometry", None)
    if cell_geometry:
        cache_key: tuple[Any, ...] | None = None
        cell_shape = None
        if cell_shape_cache is not None:
            cache_key = (
                getattr(cell, "grid_type", None),
                getattr(cell, "grid_level", None),
                getattr(cell, "space_code", None),
                getattr(cell, "topology_code", None),
            )
            cell_shape = cell_shape_cache.get(cache_key)
        if cell_shape is None:
            cell_shape = _shapely_geometry(cell_geometry)
            if cell_shape_cache is not None and cache_key is not None and cell_shape is not None:
                if len(cell_shape_cache) >= 1024:
                    cell_shape_cache.clear()
                cell_shape_cache[cache_key] = cell_shape
        if cell_shape is None:
            return False
        try:
            return bool(cell_shape.covers(polygon))
        except Exception:
            return False
    # Geohash locate omits geometry because its cell is exactly the lon/lat bbox.
    return str(getattr(cell, "grid_type", "")) == "geohash"


def _polygon_longitudes_are_continuous(geometry: dict[str, Any], polygon: Any) -> bool:
    if geometry.get("type") != "Polygon":
        return False
    rings = geometry.get("coordinates")
    if not isinstance(rings, (list, tuple)) or len(rings) != 1:
        return False
    ring = rings[0]
    if not isinstance(ring, (list, tuple)) or len(ring) < 3:
        return False
    previous_lon: float | None = None
    for point in ring:
        if not isinstance(point, (list, tuple)) or len(point) < 2:
            return False
        try:
            lon = float(point[0])
        except (TypeError, ValueError):
            return False
        if previous_lon is not None and abs(lon - previous_lon) > 180.0:
            return False
        previous_lon = lon
    min_lon, _, max_lon, _ = (float(value) for value in polygon.bounds)
    return max_lon - min_lon <= 180.0


def _plain_geojson(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _plain_geojson(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain_geojson(item) for item in value]
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            return value
    return value


def _polygon_tile_geometries(
    encoder: Any,
    request: CarbonGridPreviewRequest,
    geometry: dict[str, Any],
    polygon: Any,
    center_cell: Any,
) -> Iterator[dict[str, Any]] | None:
    """Split a large footprint into exact clipped tiles so one cover stays small.

    Cells are selected by positive-area intersection with the footprint, so the
    union of covers of polygon-clipped tiles is exactly the full cover.  Returns
    ``None`` when the footprint fits one bounded cover or cannot be split safely.
    """
    if not _polygon_longitudes_are_continuous(geometry, polygon):
        return None
    center_dimensions = _cell_bbox_dimensions(center_cell)
    if center_dimensions is None:
        return None
    west, south, east, north = (float(value) for value in polygon.bounds)
    span_x, span_y = east - west, north - south
    if span_x <= 0.0 or span_y <= 0.0:
        return None
    min_width, min_height = center_dimensions
    estimated = max(1, ceil(span_x / min_width)) * max(1, ceil(span_y / min_height))
    if estimated <= _MAX_CELLS_PER_GEOMETRY_COVER:
        return None
    for lon, lat in ((west, south), (east, south), (west, north), (east, north)):
        try:
            probe = encoder.locate(
                grid_type=request.grid_type,
                requested_grid_level=request.requested_grid_level,
                point=[lon, lat],
            )
        except Exception:
            continue
        dimensions = _cell_bbox_dimensions(probe)
        if dimensions is not None:
            min_width = min(min_width, dimensions[0])
            min_height = min(min_height, dimensions[1])
    columns = max(1, ceil(span_x / min_width))
    rows = max(1, ceil(span_y / min_height))
    estimated = columns * rows
    if estimated <= _MAX_CELLS_PER_GEOMETRY_COVER:
        return None
    if columns > _MAX_CELLS_PER_GEOMETRY_COVER:
        tile_columns = ceil(columns / _MAX_CELLS_PER_GEOMETRY_COVER)
    else:
        tile_columns = 1
    columns_per_tile = max(1, ceil(columns / tile_columns))
    rows_per_tile_capacity = max(1, _MAX_CELLS_PER_GEOMETRY_COVER // columns_per_tile)
    tile_rows = max(1, ceil(rows / rows_per_tile_capacity))
    tile_width = span_x / tile_columns
    tile_height = span_y / tile_rows

    try:
        from shapely.geometry import box, mapping
    except ImportError:
        return None

    def tiles() -> Iterator[dict[str, Any]]:
        for row_index in range(tile_rows):
            tile_south = south + row_index * tile_height
            tile_north = north if row_index == tile_rows - 1 else min(north, tile_south + tile_height)
            if tile_north <= tile_south:
                continue
            for column_index in range(tile_columns):
                tile_west = west + column_index * tile_width
                tile_east = east if column_index == tile_columns - 1 else min(east, tile_west + tile_width)
                if tile_east <= tile_west:
                    continue
                clipped = polygon.intersection(box(tile_west, tile_south, tile_east, tile_north))
                if clipped.is_empty or float(clipped.area) <= 0.0:
                    continue
                yield _plain_geojson(mapping(clipped))

    return tiles()


def _cover_carbon_geometry(encoder: Any, request: CarbonGridPreviewRequest, geometry: dict[str, Any]) -> list[Any]:
    return encoder.cover(
        grid_type=request.grid_type,
        requested_grid_level=request.requested_grid_level,
        cover_mode="intersect",
        boundary_type="polygon",
        geometry=geometry,
        bbox=None,
        crs="EPSG:4326",
    )


def _iter_carbon_geometry_cells(
    encoder: Any,
    request: CarbonGridPreviewRequest,
    geometry: dict[str, Any],
    *,
    cell_shape_cache: dict[tuple[Any, ...], Any] | None = None,
) -> Iterator[Any]:
    geometry_type = geometry.get("type")
    if geometry_type == "Point":
        yield encoder.locate(
            grid_type=request.grid_type,
            requested_grid_level=request.requested_grid_level,
            point=geometry["coordinates"],
        )
        return
    if geometry_type != "Polygon":
        yield from _cover_carbon_geometry(encoder, request, geometry)
        return
    polygon = _shapely_geometry(geometry)
    if polygon is None or polygon.is_empty or not polygon.is_valid or float(polygon.area) <= 0.0:
        yield from _cover_carbon_geometry(encoder, request, geometry)
        return
    center_cell = _locate_polygon_representative_cell(encoder, request, polygon)
    if center_cell is not None and _polygon_inside_cell(
        polygon, center_cell, cell_shape_cache=cell_shape_cache,
    ):
        yield center_cell
        return
    tiles = _polygon_tile_geometries(encoder, request, geometry, polygon, center_cell)
    if tiles is None:
        yield from _cover_carbon_geometry(encoder, request, geometry)
        return
    for tile_geometry in tiles:
        yield from _cover_carbon_geometry(encoder, request, tile_geometry)


def _carbon_footprint_item(
    scene_id: str,
    source_batch_id: str,
    observation: CarbonSatelliteObservation,
) -> dict[str, Any]:
    if observation.footprint:
        coordinates = [[float(point[0]), float(point[1])] for point in observation.footprint]
        if len(coordinates) < 3 or not all(
            isfinite(longitude) and isfinite(latitude) and -180 <= longitude <= 180 and -90 <= latitude <= 90
            for longitude, latitude in coordinates
        ):
            raise ValueError(f"carbon observation has an invalid footprint: {observation.observation_id}")
        if coordinates[0] != coordinates[-1]:
            coordinates.append(coordinates[0])
        geometry: dict[str, Any] = {"type": "Polygon", "coordinates": [coordinates]}
    else:
        longitude, latitude = float(observation.lon), float(observation.lat)
        if not isfinite(longitude) or not isfinite(latitude) or not -180 <= longitude <= 180 or not -90 <= latitude <= 90:
            raise ValueError(f"carbon observation has invalid coordinates: {observation.observation_id}")
        geometry = {"type": "Point", "coordinates": [longitude, latitude]}
    return {
        "scene_id": scene_id,
        "source_batch_id": source_batch_id,
        "observation_id": observation.observation_id,
        "source_index": observation.source_index,
        "geometry": geometry,
    }


def _carbon_preview_source_error_reason(exc: Exception) -> str:
    if str(getattr(exc, "code", "")) in {"NoSuchKey", "NoSuchObject", "NoSuchBucket"}:
        return "source_not_found"
    if isinstance(exc, FileNotFoundError):
        return "source_not_found"
    return "source_unreadable"


def build_partition_execution_request(
    request: ScenePartitionRunRequest,
    datasets: tuple[DatasetInput, ...],
) -> StrictPartitionRequest:
    """Build the executor request using the partition run as its queue key.

    Load batch IDs remain source lineage and never become execution IDs.
    """
    if not datasets:
        raise ValueError("partition run must resolve at least one dataset")
    resolved: list[DatasetInput] = []
    if len(datasets) != len(request.datasets):
        raise ValueError("resolved partition selections do not match request")
    first = request.datasets[0].partition
    missing = [
        name
        for name in ("grid_type", "requested_grid_level", "partition_method")
        if getattr(first, name) is None
    ]
    if missing:
        raise ValueError(f"dataset partition requires explicit fields: {', '.join(missing)}")
    first_method = validate_partition_method(first.grid_type, first.partition_method, datasets[0].data_type)
    for dataset, selection in zip(datasets, request.datasets, strict=True):
        if dataset.dataset_id != selection.dataset_id:
            raise ValueError(f"resolved unexpected dataset: {dataset.dataset_id}")
        partition = selection.partition
        grid_type = partition.grid_type or first.grid_type
        supplied_method = partition.partition_method if partition.partition_method is not None else first.partition_method
        method = validate_partition_method(grid_type, supplied_method, dataset.data_type)
        if method != partition.partition_method:
            partition = partition.model_copy(update={"partition_method": method})
        resolved.append(dataset.model_copy(update={
            "selection_id": selection.selection_id,
            "partition": partition,
        }))
    return StrictPartitionRequest(
        batch_id=request.partition_run_id,
        grid_type=first.grid_type,
        requested_grid_level=first.requested_grid_level,
        partition_method=first_method,
        worker_container_limit=request.worker_container_limit,
        cover_mode=first.cover_mode or "intersect",
        time_granularity=first.time_granularity or "day",
        max_cells_per_asset=0,
        datasets=tuple(resolved),
    )
