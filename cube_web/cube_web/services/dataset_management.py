from __future__ import annotations

import copy
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import RLock
from typing import Any, Callable, Iterator, Protocol
from urllib.parse import unquote, urlparse
from uuid import uuid4

from cube_split.ingest.dataset_cleanup import (
    SOURCE_BUCKET_PREFIXES,
    SOURCE_PATH_MARKERS,
    make_ingest_job_id,
)
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from cube_web.services.access_control import is_admin_role
from cube_web.services.access_control import viewer_role as canonical_viewer_role
from cube_web.services.dataset_deletion import (
    DatasetDeletionRejected,
    DeletionPlan,
    build_deletion_plan,
    execute_deletion_plan,
)
from cube_web.services.db_pool import _PostgresPool
from cube_web.services.error_messages import sanitize_ingest_record_errors


class ManagedDatasetNotFound(LookupError):
    pass


class ManagedSceneNotFound(LookupError):
    pass


class DatasetManagementConflict(RuntimeError):
    pass


class DatasetMetadataConflict(DatasetManagementConflict):
    """The dataset metadata changed after the editor loaded it."""


@dataclass(frozen=True)
class ManagedDatasetQuery:
    keyword: str | None = None
    data_type: str | None = None
    product_type: str | None = None
    ingest_status: str | None = None
    quality_status: str | None = None
    publish_status: str | None = None
    archived: bool | None = None
    time_start: datetime | None = None
    time_end: datetime | None = None
    page: int = 1
    page_size: int = 20
    sort_by: str = "updated_at"
    sort_order: str = "desc"


class DatasetManagementRepository(Protocol):
    def list_datasets(self, query: ManagedDatasetQuery, *, viewer_role: str | None = None) -> dict[str, Any]: ...

    def get_dataset(self, dataset_id: str, *, viewer_role: str | None = None) -> dict[str, Any] | None: ...

    def list_hidden_roles(self, dataset_id: str) -> list[str]: ...

    def replace_hidden_roles(self, dataset_id: str, roles: tuple[str, ...], *, actor: str) -> list[str]: ...

    def action_dataset_id(self, dataset_id: str) -> str | None: ...

    def list_detail(self, dataset_id: str, detail: str, *, limit: int, offset: int) -> tuple[list[dict[str, Any]], int]: ...

    def update_metadata(
        self, dataset_id: str, changes: dict[str, Any], *, actor: str,
        expected_updated_at: datetime | str | None = None,
    ) -> dict[str, Any]: ...

    def update_dataset_asset(
        self, dataset_id: str, source_asset_id: str, changes: dict[str, Any], *, actor: str
    ) -> dict[str, Any]: ...

    def reassign_scene(
        self, dataset_id: str, scene_id: str, target_dataset_id: str, *, reason: str, actor: str
    ) -> dict[str, Any]: ...

    def retry_failed_band_ingest(self, dataset_id: str, band_unit_id: str, *, actor: str) -> dict[str, Any]: ...

    def validate_band_grid_deletion(
        self, dataset_id: str, band_unit_id: str, grid_type: str
    ) -> None: ...

    def delete_band_grid(
        self, dataset_id: str, band_unit_id: str, grid_type: str, *, actor: str
    ) -> dict[str, Any]: ...

    def record_object_cleanup_pending(
        self, dataset_id: str, object_uris: tuple[str, ...], *, error: str | None, actor: str
    ) -> None: ...

    def mark_object_cleanup_complete(
        self, dataset_id: str, cleanup_id: str, *, actor: str
    ) -> None: ...

    def archive_dataset(self, dataset_id: str, *, reason: str, actor: str) -> dict[str, Any]: ...

    def delete_dataset(self, dataset_id: str, *, actor: str) -> dict[str, Any]: ...

    def request_dataset_deletion(self, dataset_id: str, *, actor: str, deletion_id: str) -> dict[str, Any]: ...

    def get_dataset_deletion(self, deletion_id: str) -> dict[str, Any] | None: ...

    def list_dataset_deletions(
        self, *, page: int = 1, page_size: int = 20, status: str | None = None
    ) -> dict[str, Any]: ...


DETAILS = {
    "scenes",
    "assets",
    "bands",
    "outputs",
    "grid",
    "tiles",
    "indexes",
    "ingest-records",
    "quality",
    "publications",
    "provenance",
}
SORT_COLUMNS = {
    "updated_at": "updated_at",
    "created_at": "created_at",
    "dataset_code": "dataset_code",
    "scene_count": "scene_count",
}


class DatasetManagementService:
    def __init__(
        self,
        repository: DatasetManagementRepository,
        *,
        quality_hook: Callable[[str, Any], dict[str, Any]] | None = None,
        ingest_hook: Callable[[str, Any], dict[str, Any]] | None = None,
        publish_hook: Callable[[str, Any, tuple[dict[str, str], ...]], dict[str, Any]] | None = None,
        withdraw_hook: Callable[[str, str, str, Any], dict[str, Any]] | None = None,
        grid_object_cleanup: Callable[[tuple[str, ...]], dict[str, Any]] | None = None,
    ) -> None:
        self.repository = repository
        self.quality_hook = quality_hook
        self.ingest_hook = ingest_hook
        self.publish_hook = publish_hook
        self.withdraw_hook = withdraw_hook
        self.grid_object_cleanup = grid_object_cleanup

    def list_datasets(self, query: ManagedDatasetQuery, *, viewer_role: str | None = None) -> dict[str, Any]:
        if query.sort_by not in SORT_COLUMNS or query.sort_order not in {"asc", "desc"}:
            raise ValueError("unsupported dataset sort")
        return self.repository.list_datasets(query, viewer_role=viewer_role)

    def get_dataset(self, dataset_id: str, *, viewer_role: str | None = None) -> dict[str, Any]:
        dataset = self.repository.get_dataset(dataset_id, viewer_role=viewer_role)
        if dataset is None:
            raise ManagedDatasetNotFound(dataset_id)
        return dataset

    def list_hidden_roles(self, dataset_id: str) -> list[str]:
        self.get_dataset(dataset_id)
        return self.repository.list_hidden_roles(dataset_id)

    def replace_hidden_roles(self, dataset_id: str, roles: tuple[str, ...], *, actor: str) -> list[str]:
        self.get_dataset(dataset_id)
        return self.repository.replace_hidden_roles(dataset_id, roles, actor=actor)

    def list_detail(self, dataset_id: str, detail: str, *, page: int, page_size: int, viewer_role: str | None = None) -> dict[str, Any]:
        self.get_dataset(dataset_id, viewer_role=viewer_role)
        if detail not in DETAILS:
            raise ValueError(f"unknown dataset detail: {detail}")
        items, total = self.repository.list_detail(
            dataset_id, detail, limit=page_size, offset=(page - 1) * page_size
        )
        if detail == "ingest-records":
            items = [sanitize_ingest_record_errors(item) for item in items]
        return {"items": items, "total": total, "page": page, "page_size": page_size}

    def update_metadata(
        self, dataset_id: str, changes: dict[str, Any], *, actor: str,
        expected_updated_at: datetime | str | None = None,
    ) -> dict[str, Any]:
        self.get_dataset(dataset_id)
        return self.repository.update_metadata(
            dataset_id, changes, actor=actor, expected_updated_at=expected_updated_at,
        )

    def update_dataset_asset(
        self, dataset_id: str, source_asset_id: str, changes: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        """Update a dataset asset definition (source URI/checksum) atomically.

        ``scene_assets`` is the authoritative source for first submission and
        retry re-materialization, while ``partition_dataset_assets`` is read by
        quality rules. Updating both keeps the two read paths consistent so a
        source fix takes effect everywhere.
        """
        for field in ("source_uri", "cog_uri"):
            value = changes.get(field)
            if value is None:
                continue
            parsed = urlparse(str(value))
            if (
                parsed.scheme.lower() != "s3"
                or not parsed.netloc
                or not parsed.path.strip("/")
                or parsed.query
                or parsed.fragment
            ):
                raise DatasetManagementConflict(f"{field} must be a valid s3:// URI")
        checksum = changes.get("checksum")
        if checksum is not None and re.fullmatch(r"[0-9a-f]{64}", str(checksum)) is None:
            raise DatasetManagementConflict("checksum must be 64 lowercase hexadecimal characters")
        self.get_dataset(dataset_id)
        return self.repository.update_dataset_asset(dataset_id, source_asset_id, changes, actor=actor)

    def _pending_object_cleanup(
        self,
        dataset_id: str,
        object_uris: tuple[str, ...],
        *,
        actor: str,
        error: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        pending = dict(details or {})
        pending.update({
            "status": "pending",
            "object_count": len(object_uris),
            "object_uris": list(object_uris),
        })
        if error:
            pending["error"] = error
        recorder = getattr(self.repository, "record_object_cleanup_pending", None)
        if recorder is None:
            pending["durable"] = False
            pending["persistence_error"] = "repository does not support pending cleanup records"
            return pending
        try:
            recorder(dataset_id, object_uris, error=error, actor=actor)
        except Exception as exc:  # pragma: no cover - persistence failure is environment-specific.
            raise DatasetManagementConflict(
                "object cleanup failed and its durable retry record could not be persisted"
            ) from exc
        else:
            pending["durable"] = True
        return pending

    def _ack_object_cleanup(self, dataset_id: str, cleanup_id: str | None, *, actor: str) -> None:
        if not cleanup_id:
            return
        marker = getattr(self.repository, "mark_object_cleanup_complete", None)
        if marker is None:
            raise DatasetManagementConflict("object cleanup acknowledgement is not configured")
        try:
            marker(dataset_id, cleanup_id, actor=actor)
        except Exception as exc:  # pragma: no cover - persistence failure is environment-specific.
            raise DatasetManagementConflict(
                "object cleanup completed but its durable acknowledgement failed; pending record retained"
            ) from exc

    def reassign_scene(
        self, dataset_id: str, scene_id: str, target_dataset_id: str, *, reason: str, actor: str
    ) -> dict[str, Any]:
        self.get_dataset(dataset_id)
        self.get_dataset(target_dataset_id)
        return self.repository.reassign_scene(
            dataset_id, scene_id, target_dataset_id, reason=reason, actor=actor
        )

    def request_quality(self, dataset_id: str, actor: Any) -> dict[str, Any]:
        self.get_dataset(dataset_id)
        if self.quality_hook is None:
            raise DatasetManagementConflict("quality service is not configured")
        target_id = self.repository.action_dataset_id(dataset_id)
        if target_id is None:
            raise DatasetManagementConflict("managed quality is not available for this dataset")
        return self.quality_hook(target_id, actor)

    def retry_failed_band_ingest(self, dataset_id: str, band_unit_id: str, *, actor: str) -> dict[str, Any]:
        self.get_dataset(dataset_id)
        return sanitize_ingest_record_errors(
            self.repository.retry_failed_band_ingest(dataset_id, band_unit_id, actor=actor)
        )

    def validate_band_grid_deletion(self, dataset_id: str, band_unit_id: str, grid_type: str) -> None:
        self.get_dataset(dataset_id)
        if grid_type not in {"geohash", "mgrs", "isea4h"}:
            raise ValueError(f"unsupported grid type: {grid_type}")
        self.repository.validate_band_grid_deletion(dataset_id, band_unit_id, grid_type)

    def queue_band_grid_deletion(
        self,
        dataset_id: str,
        band_unit_id: str,
        grid_type: str,
        *,
        actor: str,
        task_store: Any,
    ) -> dict[str, Any]:
        self.validate_band_grid_deletion(dataset_id, band_unit_id, grid_type)
        operation = f"delete_band_grid:{dataset_id}:{band_unit_id}:{grid_type}"
        task = task_store.submit_if_absent(
            data_type="management",
            operation=operation,
            runner=lambda: self.delete_band_grid(dataset_id, band_unit_id, grid_type, actor=actor),
            allow_running_cancel=False,
        )
        return {
            **task.to_dict(),
            "dataset_id": dataset_id,
            "band_unit_id": band_unit_id,
            "grid_type": grid_type,
        }

    def delete_band_grid(
        self, dataset_id: str, band_unit_id: str, grid_type: str, *, actor: str
    ) -> dict[str, Any]:
        self.get_dataset(dataset_id)
        if grid_type not in {"geohash", "mgrs", "isea4h"}:
            raise ValueError(f"unsupported grid type: {grid_type}")
        result = self.repository.delete_band_grid(dataset_id, band_unit_id, grid_type, actor=actor)
        object_uris = tuple(str(value) for value in result.pop("object_uris", ()) if value)
        cleanup_id = str(result.pop("object_cleanup_id", "") or "") or None
        if object_uris and self.grid_object_cleanup is not None:
            try:
                cleanup_result = self.grid_object_cleanup(object_uris)
            except Exception as exc:  # pragma: no cover - storage failure is environment-specific.
                if cleanup_id:
                    result["object_cleanup"] = {
                        "status": "pending", "error": type(exc).__name__,
                        "object_count": len(object_uris), "object_uris": list(object_uris),
                        "cleanup_id": cleanup_id, "durable": True,
                    }
                else:
                    result["object_cleanup"] = self._pending_object_cleanup(
                        dataset_id, object_uris, actor=actor, error=type(exc).__name__
                    )
            else:
                if isinstance(cleanup_result, dict) and cleanup_result.get("status") == "pending":
                    if cleanup_id:
                        result["object_cleanup"] = {
                            **cleanup_result,
                            "status": "pending", "object_count": len(object_uris),
                            "object_uris": list(object_uris), "cleanup_id": cleanup_id,
                            "durable": True,
                        }
                    else:
                        result["object_cleanup"] = self._pending_object_cleanup(
                            dataset_id,
                            object_uris,
                            actor=actor,
                            error=str(cleanup_result.get("error") or "cleanup_pending"),
                            details=cleanup_result,
                        )
                else:
                    self._ack_object_cleanup(dataset_id, cleanup_id, actor=actor)
                    result["object_cleanup"] = cleanup_result
        elif object_uris:
            if cleanup_id:
                result["object_cleanup"] = {
                    "status": "pending", "object_count": len(object_uris),
                    "object_uris": list(object_uris), "cleanup_id": cleanup_id,
                    "durable": True,
                }
            else:
                result["object_cleanup"] = self._pending_object_cleanup(
                    dataset_id, object_uris, actor=actor
                )
        return result

    def request_ingest(self, dataset_id: str, actor: Any) -> dict[str, Any]:
        self.get_dataset(dataset_id)
        if self.ingest_hook is None:
            raise DatasetManagementConflict("ingest service is not configured")
        target_id = self.repository.action_dataset_id(dataset_id)
        if target_id is None:
            raise DatasetManagementConflict("manual ingest requires a managed partition output")
        return self.ingest_hook(target_id, actor)

    def publish(self, dataset_id: str, actor: Any, targets: tuple[dict[str, str], ...] = ()) -> dict[str, Any]:
        dataset = self.get_dataset(dataset_id)
        if dataset.get("quality_status") != "pass":
            raise DatasetManagementConflict("publication requires a passing quality decision")
        if dataset.get("ingest_status") != "completed":
            raise DatasetManagementConflict("publication requires completed ingest")
        if self.publish_hook is None:
            raise DatasetManagementConflict("publication service is not configured")
        target_id = self.repository.action_dataset_id(dataset_id)
        if target_id is None:
            raise DatasetManagementConflict("publication requires a managed quality snapshot")
        if targets:
            return self.publish_hook(target_id, actor, targets)
        return self.publish_hook(target_id, actor)

    def withdraw(self, dataset_id: str, publication_id: str, reason: str, actor: Any) -> dict[str, Any]:
        self.get_dataset(dataset_id)
        if self.withdraw_hook is None:
            raise DatasetManagementConflict("publication service is not configured")
        target_id = self.repository.action_dataset_id(dataset_id)
        if target_id is None:
            raise DatasetManagementConflict("publication requires a managed quality snapshot")
        return self.withdraw_hook(target_id, publication_id, reason, actor)

    def archive(self, dataset_id: str, *, reason: str, actor: str) -> dict[str, Any]:
        self.get_dataset(dataset_id)
        return self.repository.archive_dataset(dataset_id, reason=reason, actor=actor)

    def delete_dataset(self, dataset_id: str, *, actor: str) -> dict[str, Any]:
        """Delete a dataset and its managed partition/load-batch records.

        Synchronous entry point for internal callers (the load-batch cascade).
        The HTTP layer uses :meth:`request_deletion` instead, which defers the
        expensive part to the background worker.
        """
        self.get_dataset(dataset_id)
        result = self.repository.delete_dataset(dataset_id, actor=actor)
        object_uris = tuple(str(value) for value in result.pop("object_uris", ()) if value)
        if not object_uris:
            result["object_cleanup"] = {"status": "not_applicable", "object_count": 0}
            return result
        if self.grid_object_cleanup is None:
            result["object_cleanup"] = {
                "status": "pending",
                "object_count": len(object_uris),
                "object_uris": list(object_uris),
                "durable": False,
                "error": "object cleanup is not configured",
            }
            return result
        try:
            cleanup_result = self.grid_object_cleanup(object_uris)
        except Exception as exc:  # pragma: no cover - storage failure is environment-specific.
            result["object_cleanup"] = {
                "status": "pending",
                "object_count": len(object_uris),
                "object_uris": list(object_uris),
                "durable": False,
                "error": type(exc).__name__,
            }
        else:
            result["object_cleanup"] = cleanup_result or {
                "status": "completed", "object_count": len(object_uris),
            }
        return result

    def request_deletion(self, dataset_id: str, *, actor: str) -> dict[str, Any]:
        """Queue a dataset deletion and return its job record (HTTP 202).

        Only the plan is built here, in one short transaction; the rows, the
        scenes and the objects are removed by the background worker so a large
        dataset can no longer hold a request (and the database) hostage.
        """
        self.get_dataset(dataset_id)
        return self.repository.request_dataset_deletion(
            dataset_id, actor=actor, deletion_id=f"dataset-deletion-{uuid4().hex}"
        )

    def get_deletion(self, deletion_id: str) -> dict[str, Any]:
        record = self.repository.get_dataset_deletion(deletion_id)
        if record is None:
            raise ManagedDatasetNotFound(deletion_id)
        return record

    def list_deletions(
        self, *, page: int = 1, page_size: int = 20, status: str | None = None
    ) -> dict[str, Any]:
        return self.repository.list_dataset_deletions(page=page, page_size=page_size, status=status)


class InMemoryDatasetManagementRepository:
    """Small deterministic repository used by API and service tests."""

    def __init__(
        self,
        *,
        datasets: dict[str, dict[str, Any]] | None = None,
        details: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
    ) -> None:
        self.datasets = copy.deepcopy(datasets or {})
        self.details = copy.deepcopy(details or {})
        self.metadata_audit: list[dict[str, Any]] = []
        self.scene_audit: list[dict[str, Any]] = []
        self.object_cleanup_pending: list[dict[str, Any]] = []
        self.deletions: dict[str, dict[str, Any]] = {}
        self.hidden_roles: dict[str, set[str]] = {}
        self._lock = RLock()

    def list_datasets(self, query: ManagedDatasetQuery, *, viewer_role: str | None = None) -> dict[str, Any]:
        with self._lock:
            rows = [self._overview(dataset_id) for dataset_id in self.datasets if self._visible(dataset_id, viewer_role)]
            rows = [row for row in rows if self._matches(row, query)]
            reverse = query.sort_order == "desc"
            rows.sort(key=lambda row: (row.get(query.sort_by) is not None, row.get(query.sort_by), row["dataset_id"]), reverse=reverse)
            total = len(rows)
            start = (query.page - 1) * query.page_size
            page = rows[start : start + query.page_size]
            all_rows = [self._overview(dataset_id) for dataset_id in self.datasets if self._visible(dataset_id, viewer_role)]
            return {
                "items": page,
                "total": total,
                "page": query.page,
                "page_size": query.page_size,
                "summary": {
                    "dataset_count": len(all_rows),
                    "scene_count": sum(row["scene_count"] for row in all_rows),
                    "ready_scene_count": sum(row["ready_scene_count"] for row in all_rows),
                    "failed_scene_count": sum(row["failed_scene_count"] for row in all_rows),
                },
            }

    def get_dataset(self, dataset_id: str, *, viewer_role: str | None = None) -> dict[str, Any] | None:
        with self._lock:
            return self._overview(dataset_id) if dataset_id in self.datasets and self._visible(dataset_id, viewer_role) else None

    def list_hidden_roles(self, dataset_id: str) -> list[str]:
        with self._lock:
            self._dataset(dataset_id)
            return sorted(self.hidden_roles.get(dataset_id, set()))

    def replace_hidden_roles(self, dataset_id: str, roles: tuple[str, ...], *, actor: str) -> list[str]:
        with self._lock:
            self._dataset(dataset_id)
            self.hidden_roles[dataset_id] = set(roles)
            return sorted(self.hidden_roles[dataset_id])

    def action_dataset_id(self, dataset_id: str) -> str | None:
        with self._lock:
            row = self._dataset(dataset_id)
            return dataset_id if row.get("current_output_version") else None

    def list_detail(self, dataset_id: str, detail: str, *, limit: int, offset: int) -> tuple[list[dict[str, Any]], int]:
        with self._lock:
            rows = copy.deepcopy(self.details.get(dataset_id, {}).get(detail, []))
            if detail == "scenes":
                bands_by_scene: dict[str, list[dict[str, Any]]] = {}
                for band in self.details.get(dataset_id, {}).get("bands", []):
                    bands_by_scene.setdefault(str(band.get("scene_id") or ""), []).append(copy.deepcopy(band))
                for scene in rows:
                    scene["bands"] = bands_by_scene.get(str(scene.get("scene_id") or ""), [])
            if detail == "tiles":
                quality_rows = self.details.get(dataset_id, {}).get("quality", [])
                for row in rows:
                    if row.get("quality_run_id"):
                        continue
                    matching_quality = [
                        quality for quality in quality_rows
                        if row.get("output_version") and quality.get("output_version") == row.get("output_version")
                    ]
                    if matching_quality:
                        row["quality_run_id"] = matching_quality[-1].get("quality_run_id")
                        row["quality_status"] = matching_quality[-1].get("status")
            if detail == "ingest-records":
                for row in rows:
                    provenance = row.get("provenance") or {}
                    if isinstance(provenance, dict) and provenance.get("quality_run_id"):
                        row["quality_run_id"] = provenance["quality_run_id"]
            if detail == "provenance":
                rows.extend(copy.deepcopy([row for row in self.scene_audit if row.get("dataset_id") == dataset_id or row.get("previous_dataset_id") == dataset_id]))
                rows.extend(copy.deepcopy([row for row in self.metadata_audit if row.get("dataset_id") == dataset_id]))
            return rows[offset : offset + limit], len(rows)

    def update_metadata(
        self, dataset_id: str, changes: dict[str, Any], *, actor: str,
        expected_updated_at: datetime | str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            row = self._dataset(dataset_id)
            current_updated_at = _parse_timestamp(row.get("updated_at"))
            _require_current_metadata(current_updated_at, expected_updated_at)
            before = {key: copy.deepcopy(row.get(key)) for key in changes}
            row.update(copy.deepcopy(changes))
            row["updated_at"] = _format_timestamp(_next_timestamp(current_updated_at))
            self.metadata_audit.append({
                "action": "metadata_update", "dataset_id": dataset_id, "before": before,
                "after": copy.deepcopy(changes), "changed_by": actor, "changed_at": row["updated_at"],
            })
            return self._overview(dataset_id)

    def update_dataset_asset(
        self, dataset_id: str, source_asset_id: str, changes: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        with self._lock:
            assets = self.details.get(dataset_id, {}).get("assets", [])
            asset = next((row for row in assets if str(row.get("asset_id") or "") == source_asset_id), None)
            if asset is None:
                raise ManagedSceneNotFound(source_asset_id)
            for key in ("source_uri", "cog_uri", "checksum"):
                if key in changes and changes[key] is not None:
                    asset[key] = changes[key]
            asset["updated_at"] = _now_text()
            return copy.deepcopy(asset)

    def reassign_scene(
        self, dataset_id: str, scene_id: str, target_dataset_id: str, *, reason: str, actor: str
    ) -> dict[str, Any]:
        with self._lock:
            scenes = self.details.get(dataset_id, {}).get("scenes", [])
            scene = next((row for row in scenes if row.get("scene_id") == scene_id), None)
            if scene is None:
                raise ManagedSceneNotFound(scene_id)
            if dataset_id == target_dataset_id:
                raise DatasetManagementConflict("scene already belongs to the target dataset")
            target_scenes = self.details.setdefault(target_dataset_id, {}).setdefault("scenes", [])
            if any(row.get("scene_key") == scene.get("scene_key") for row in target_scenes):
                raise DatasetManagementConflict("target dataset already contains this scene key")
            scenes.remove(scene)
            scene["dataset_id"] = target_dataset_id
            scene["updated_at"] = _now_text()
            target_scenes.append(scene)
            audit = {
                "audit_id": f"audit-{uuid4()}", "scene_id": scene_id,
                "previous_dataset_id": dataset_id, "dataset_id": target_dataset_id,
                "action": "reassign", "reason": reason, "changed_by": actor,
                "changed_at": scene["updated_at"], "relation_type": "scene_reassignment",
            }
            self.scene_audit.append(audit)
            return copy.deepcopy(audit)

    def retry_failed_band_ingest(self, dataset_id: str, band_unit_id: str, *, actor: str) -> dict[str, Any]:
        with self._lock:
            rows = self.details.get(dataset_id, {}).get("ingest-records", [])
            row = next((item for item in reversed(rows) if band_unit_id in item.get("band_unit_ids", [])), None)
            if row is None:
                raise ManagedSceneNotFound(band_unit_id)
            if row.get("status") != "failed":
                raise DatasetManagementConflict("only a failed band ingest can be retried")
            row.update(status="queued", error_message=None, updated_at=_now_text(), requested_by=actor)
            return copy.deepcopy(row)

    def validate_band_grid_deletion(self, dataset_id: str, band_unit_id: str, grid_type: str) -> None:
        with self._lock:
            self._dataset(dataset_id)
            bands = self.details.get(dataset_id, {}).get("bands", [])
            band = next((row for row in bands if row.get("band_unit_id") == band_unit_id), None)
            if band is None:
                raise ManagedSceneNotFound(band_unit_id)
            statuses = [
                row for row in band.get("grid_statuses", []) if row.get("grid_type") == grid_type
            ]
            if any(row.get("partition_status") in {"queued", "running"} for row in statuses):
                raise DatasetManagementConflict("剖分中的格网不能删除")
            if any(row.get("quality_status") == "running" for row in statuses):
                raise DatasetManagementConflict("质检中的格网不能删除")
            if any(row.get("ingest_status") in {"queued", "running"} for row in statuses):
                raise DatasetManagementConflict("入库中的格网不能删除")

    def delete_band_grid(
        self, dataset_id: str, band_unit_id: str, grid_type: str, *, actor: str
    ) -> dict[str, Any]:
        del actor
        with self._lock:
            self._dataset(dataset_id)
            bands = self.details.get(dataset_id, {}).get("bands", [])
            band = next((row for row in bands if row.get("band_unit_id") == band_unit_id), None)
            if band is None:
                raise ManagedSceneNotFound(band_unit_id)
            statuses = [
                row for row in band.get("grid_statuses", []) if row.get("grid_type") == grid_type
            ]
            if any(row.get("partition_status") in {"queued", "running"} for row in statuses):
                raise DatasetManagementConflict("剖分中的格网不能删除")
            if any(row.get("quality_status") == "running" for row in statuses):
                raise DatasetManagementConflict("质检中的格网不能删除")
            if any(row.get("ingest_status") in {"queued", "running"} for row in statuses):
                raise DatasetManagementConflict("入库中的格网不能删除")
            details = self.details.setdefault(dataset_id, {})
            grid_rows = details.setdefault("grid", [])
            deleted_cells = sum(
                1 for row in grid_rows
                if row.get("grid_type") == grid_type
                and row.get("band_unit_id") == band_unit_id
            )
            details["grid"] = [
                row for row in grid_rows
                if not (row.get("grid_type") == grid_type and row.get("band_unit_id") == band_unit_id)
            ]
            tiles = details.setdefault("tiles", [])
            indexes = details.setdefault("indexes", [])
            source_asset_id = band.get("asset_id") or band.get("source_asset_id")
            band_code = band.get("band_code")
            tile_ids = {
                row.get("output_id") for row in tiles
                if row.get("source_asset_id") == source_asset_id
                and row.get("band_code") == band_code
                and row.get("grid_type") == grid_type
            }
            index_ids = {
                row.get("output_id") for row in indexes
                if row.get("source_asset_id") == source_asset_id
                and row.get("band_code") == band_code
                and row.get("grid_type") == grid_type
            }
            details["tiles"] = [row for row in tiles if row.get("output_id") not in tile_ids]
            details["indexes"] = [row for row in indexes if row.get("output_id") not in index_ids]
            output_versions = {
                str(row.get("output_version")) for row in statuses if row.get("output_version")
            }
            deleted_ingest_records = 0
            retained_ingest_records = []
            for record in details.setdefault("ingest-records", []):
                record_band_ids = [str(value) for value in (record.get("band_unit_ids") or [])]
                same_scene = not record.get("scene_id") or record.get("scene_id") == band.get("scene_id")
                same_version = not output_versions or str(record.get("output_version")) in output_versions
                if band_unit_id not in record_band_ids or not same_scene or not same_version:
                    retained_ingest_records.append(record)
                    continue
                remaining_band_ids = [value for value in record_band_ids if value != band_unit_id]
                if remaining_band_ids:
                    record["band_unit_ids"] = remaining_band_ids
                    retained_ingest_records.append(record)
                else:
                    deleted_ingest_records += 1
            details["ingest-records"] = retained_ingest_records
            for row in details["grid"]:
                if row.get("grid_type") != grid_type:
                    continue
                row["tile_count"] = sum(
                    1 for tile in details["tiles"]
                    if tile.get("output_version") == row.get("output_version")
                    and tile.get("grid_type") == row.get("grid_type")
                    and tile.get("space_code") == row.get("space_code")
                )
                row["index_count"] = sum(
                    1 for index in details["indexes"]
                    if index.get("output_version") == row.get("output_version")
                    and index.get("grid_type") == row.get("grid_type")
                    and index.get("space_code") == row.get("space_code")
                )
            band["grid_statuses"] = [row for row in band.get("grid_statuses", []) if row.get("grid_type") != grid_type]
            return {
                "dataset_id": dataset_id,
                "band_unit_id": band_unit_id,
                "grid_type": grid_type,
                "deleted_statuses": len(statuses),
                "deleted_tiles": len(tile_ids),
                "deleted_indexes": len(index_ids),
                "deleted_grid_cells": deleted_cells,
                "deleted_ingest_records": deleted_ingest_records,
                "object_cleanup": {"status": "not_applicable", "object_count": 0},
            }

    def record_object_cleanup_pending(
        self, dataset_id: str, object_uris: tuple[str, ...], *, error: str | None, actor: str
    ) -> None:
        with self._lock:
            self._dataset(dataset_id)
            self.object_cleanup_pending.append({
                "dataset_id": dataset_id,
                "object_uris": list(object_uris),
                "error": error,
                "actor": actor,
                "created_at": _now_text(),
            })

    def mark_object_cleanup_complete(
        self, dataset_id: str, cleanup_id: str, *, actor: str
    ) -> None:
        del dataset_id, cleanup_id, actor

    def archive_dataset(self, dataset_id: str, *, reason: str, actor: str) -> dict[str, Any]:
        with self._lock:
            row = self._dataset(dataset_id)
            if row.get("status") != "archived":
                row["status"] = "archived"
                row["updated_at"] = _now_text()
                self.metadata_audit.append({
                    "action": "archive", "dataset_id": dataset_id, "reason": reason,
                    "changed_by": actor, "changed_at": row["updated_at"], "physical_data_deleted": False,
                })
            return self._overview(dataset_id)

    def request_dataset_deletion(
        self, dataset_id: str, *, actor: str, deletion_id: str
    ) -> dict[str, Any]:
        """Test double: performs the deletion at once and records a finished job.

        The production repository only records a queued plan, because the real
        work belongs to the background worker; the in-memory repository has no
        worker, so it keeps the API tests synchronous.
        """
        with self._lock:
            active = next(
                (
                    row
                    for row in self.deletions.values()
                    if row["dataset_id"] == dataset_id and row["status"] in {"queued", "running"}
                ),
                None,
            )
            if active is not None:
                raise DatasetManagementConflict(
                    "数据集已有进行中的删除任务（deletion_id=%s）" % active["deletion_id"]
                )
        self.delete_dataset(dataset_id, actor=actor, deletion_id=deletion_id)
        with self._lock:
            return dict(self.deletions[deletion_id])

    def get_dataset_deletion(self, deletion_id: str) -> dict[str, Any] | None:
        with self._lock:
            record = self.deletions.get(deletion_id)
            return copy.deepcopy(record) if record else None

    def list_dataset_deletions(
        self, *, page: int = 1, page_size: int = 20, status: str | None = None
    ) -> dict[str, Any]:
        with self._lock:
            rows = [
                copy.deepcopy(row)
                for row in sorted(self.deletions.values(), key=lambda row: row["requested_at"], reverse=True)
                if status is None or row["status"] == status
            ]
        offset = (max(1, int(page)) - 1) * max(1, int(page_size))
        return {
            "items": rows[offset : offset + max(1, int(page_size))],
            "total": len(rows),
            "page": max(1, int(page)),
            "page_size": max(1, int(page_size)),
        }

    def delete_dataset(
        self, dataset_id: str, *, actor: str, deletion_id: str | None = None
    ) -> dict[str, Any]:
        with self._lock:
            self._dataset(dataset_id)
            details = self.details.get(dataset_id, {})
            active_statuses = {"queued", "running", "retrying", "cancel_requested", "partitioning", "ingesting"}
            grid_statuses = [
                status
                for band in details.get("bands", [])
                for status in band.get("grid_statuses", [])
            ]
            if any(
                status.get("partition_status") in active_statuses
                or status.get("quality_status") == "running"
                or status.get("ingest_status") in {"queued", "running"}
                for status in grid_statuses
            ):
                raise DatasetManagementConflict("数据集存在运行中的剖分、质检或入库任务，请先终止任务")
            if any(
                row.get("status") in active_statuses
                for key in ("outputs", "quality", "ingest-records")
                for row in details.get(key, [])
            ):
                raise DatasetManagementConflict("数据集存在运行中的剖分、质检或入库任务，请先终止任务")

            object_uris = {
                str(row.get(field))
                for key, field in (("tiles", "tile_uri"), ("indexes", "value_ref_uri"))
                for row in details.get(key, [])
                if _owned_partition_object(row.get(field), dataset_id)
            }
            counts = {
                "deleted_scenes": len(details.get("scenes", [])),
                "deleted_partition_records": sum(
                    len(details.get(key, []))
                    for key in ("outputs", "grid", "tiles", "indexes", "quality", "publications", "ingest-records")
                ),
                "deleted_load_batches": len(details.get("load_batches", [])),
            }
            record = {
                "deletion_id": deletion_id or "",
                "dataset_id": dataset_id,
                "dataset_title": str(self.datasets[dataset_id].get("dataset_title") or ""),
                "status": "succeeded",
                "requested_by": actor,
                "requested_at": _now_text(),
                "started_at": _now_text(),
                "finished_at": _now_text(),
                "attempt_count": 1,
                "progress": {"deleted_total": sum(counts.values()), "steps": []},
                "result": {"deleted_scenes": counts["deleted_scenes"]},
                "error_message": None,
                "updated_at": _now_text(),
            }
            if deletion_id is not None:
                self.deletions[deletion_id] = record
            del self.datasets[dataset_id]
            self.details.pop(dataset_id, None)
            self.hidden_roles.pop(dataset_id, None)
            self.scene_audit[:] = [
                row for row in self.scene_audit
                if row.get("dataset_id") != dataset_id and row.get("previous_dataset_id") != dataset_id
            ]
            self.metadata_audit[:] = [row for row in self.metadata_audit if row.get("dataset_id") != dataset_id]
            return {
                "dataset_id": dataset_id,
                "deleted": True,
                **counts,
                "object_uris": sorted(object_uris),
                "deleted_by": actor,
            }

    def _dataset(self, dataset_id: str) -> dict[str, Any]:
        try:
            return self.datasets[dataset_id]
        except KeyError as exc:
            raise ManagedDatasetNotFound(dataset_id) from exc

    def _visible(self, dataset_id: str, viewer_role: str | None) -> bool:
        return viewer_role is None or is_admin_role(viewer_role) or canonical_viewer_role(viewer_role) not in self.hidden_roles.get(dataset_id, set())

    def _overview(self, dataset_id: str) -> dict[str, Any]:
        row = copy.deepcopy(self._dataset(dataset_id))
        scenes = self.details.get(dataset_id, {}).get("scenes", [])
        ingest = self.details.get(dataset_id, {}).get("ingest-records", [])
        quality = self.details.get(dataset_id, {}).get("quality", [])
        publications = self.details.get(dataset_id, {}).get("publications", [])
        times = sorted(value for value in (scene.get("acquisition_time") for scene in scenes) if value)
        bboxes = [scene["bbox"] for scene in scenes if isinstance(scene.get("bbox"), list) and len(scene["bbox"]) == 4]
        spatial_extent = None
        if bboxes:
            spatial_extent = [
                min(bbox[0] for bbox in bboxes), min(bbox[1] for bbox in bboxes),
                max(bbox[2] for bbox in bboxes), max(bbox[3] for bbox in bboxes),
            ]
        row.update(
            scene_count=len(scenes),
            ready_scene_count=sum(scene.get("status") == "available" for scene in scenes),
            failed_scene_count=sum(scene.get("status") == "failed" for scene in scenes),
            time_start=times[0] if times else None,
            time_end=times[-1] if times else None,
            ingest_status=ingest[-1].get("status") if ingest else "pending",
            quality_status=quality[-1].get("status") if quality else "pending",
            publish_status=publications[-1].get("status") if publications else "unpublished",
            archived=row.get("status") == "archived",
            spatial_extent=spatial_extent or row.get("spatial_extent"),
        )
        return row

    @staticmethod
    def _matches(row: dict[str, Any], query: ManagedDatasetQuery) -> bool:
        if query.keyword:
            needle = query.keyword.casefold()
            values = (row.get("dataset_id"), row.get("dataset_code"), row.get("dataset_title"), row.get("keywords"))
            if not any(needle in str(value or "").casefold() for value in values):
                return False
        for field in ("data_type", "product_type", "ingest_status", "quality_status", "publish_status"):
            expected = getattr(query, field)
            if expected and row.get(field) != expected:
                return False
        if query.archived is not None and row.get("archived") != query.archived:
            return False
        if query.time_start and (not row.get("time_end") or str(row["time_end"]) < query.time_start.isoformat()):
            return False
        if query.time_end and (not row.get("time_start") or str(row["time_start"]) > query.time_end.isoformat()):
            return False
        return True


class OpenGaussDatasetManagementRepository:
    def __init__(self, dsn: str | None, *, connection_factory: Any | None = None) -> None:
        self.dsn = dsn
        self.connection_factory = connection_factory

    def list_datasets(self, query: ManagedDatasetQuery, *, viewer_role: str | None = None) -> dict[str, Any]:
        where, params = self._filters(query)
        visibility, visibility_params = self._visibility_filter(viewer_role)
        # A dataset with a queued/running deletion is on its way out; hiding it keeps
        # every client consistent with the 202 the operator already received, not
        # just the browser that happens to be polling.
        where = " AND ".join(part for part in (where, visibility, ACTIVE_DELETION_FILTER) if part)
        params = (*params, *visibility_params)
        base = self._overview_sql(where)
        sort = SORT_COLUMNS[query.sort_by]
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(f"SELECT * FROM ({base}) managed ORDER BY {sort} {query.sort_order}, dataset_id {query.sort_order} LIMIT %s OFFSET %s", (*params, query.page_size, (query.page - 1) * query.page_size))
            items = [self._normalize(row) for row in cursor.fetchall()]
            cursor.execute(f"SELECT COUNT(*) AS total FROM ({base}) managed", params)
            total = int(cursor.fetchone()["total"])
            cursor.execute(
                "SELECT count(DISTINCT d.dataset_id) AS dataset_count, count(s.scene_id) AS scene_count, "
                "count(s.scene_id) FILTER (WHERE s.status='available') AS ready_scene_count, "
                "count(s.scene_id) FILTER (WHERE s.status='failed') AS failed_scene_count "
                "FROM datasets d LEFT JOIN scenes s ON s.dataset_id=d.dataset_id "
                f"WHERE {self._canonical_dataset_filter('d')} AND ({visibility or 'TRUE'}) "
                f"AND {ACTIVE_DELETION_FILTER}",
                visibility_params,
            )
            summary = self._normalize(cursor.fetchone())
        return {"items": items, "total": total, "page": query.page, "page_size": query.page_size, "summary": summary}

    def get_dataset(self, dataset_id: str, *, viewer_role: str | None = None) -> dict[str, Any] | None:
        visibility, visibility_params = self._visibility_filter(viewer_role)
        where = " AND ".join(part for part in ("d.dataset_id = %s", visibility) if part)
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(f"SELECT * FROM ({self._overview_sql(where)}) managed", (dataset_id, *visibility_params))
            row = cursor.fetchone()
            return None if row is None else self._normalize(row)

    def list_hidden_roles(self, dataset_id: str) -> list[str]:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("SELECT role FROM dataset_role_restrictions WHERE dataset_id=%s ORDER BY role", (dataset_id,))
            return [str(row["role"]) for row in cursor.fetchall()]

    def replace_hidden_roles(self, dataset_id: str, roles: tuple[str, ...], *, actor: str) -> list[str]:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("DELETE FROM dataset_role_restrictions WHERE dataset_id=%s", (dataset_id,))
            if roles:
                cursor.executemany(
                    "INSERT INTO dataset_role_restrictions (dataset_id,role,created_by) VALUES (%s,%s,%s)",
                    [(dataset_id, role, actor) for role in roles],
                )
        return list(roles)

    def action_dataset_id(self, dataset_id: str) -> str | None:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                """
                SELECT EXISTS (SELECT 1 FROM partition_datasets pd WHERE pd.dataset_id=d.dataset_id) AS output_exists
                FROM datasets d WHERE d.dataset_id=%s
                """,
                (dataset_id,),
            )
            row = cursor.fetchone()
            if row is None:
                raise ManagedDatasetNotFound(dataset_id)
            return dataset_id if row["output_exists"] else None

    def list_detail(self, dataset_id: str, detail: str, *, limit: int, offset: int) -> tuple[list[dict[str, Any]], int]:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            sql, params = self._detail_sql(detail, dataset_id)
            cursor.execute(f"SELECT * FROM ({sql}) detail_rows LIMIT %s OFFSET %s", (*params, limit, offset))
            items = [self._normalize(row) for row in cursor.fetchall()]
            if detail == "scenes" and items:
                scene_ids = [str(item["scene_id"]) for item in items]
                cursor.execute(
                    """SELECT sb.* FROM scene_bands sb JOIN scene_assets sa
                       ON sa.scene_id=sb.scene_id AND sa.asset_id=sb.asset_id
                       WHERE sb.scene_id=ANY(%s::text[]) AND sa.asset_role='data'
                       ORDER BY sb.scene_id,sb.display_order,sb.band_code""",
                    (scene_ids,),
                )
                bands_by_scene: dict[str, list[dict[str, Any]]] = {}
                for band in cursor.fetchall():
                    bands_by_scene.setdefault(str(band["scene_id"]), []).append(self._normalize(band))
                band_unit_ids = [str(band["band_unit_id"]) for bands in bands_by_scene.values() for band in bands if band.get("band_unit_id")]
                cursor.execute(
                    "SELECT * FROM partition_data_unit_grid_status WHERE band_unit_id=ANY(%s::text[]) "
                    "ORDER BY band_unit_id,grid_type,grid_level",
                    (band_unit_ids,),
                )
                grid_statuses: dict[str, list[dict[str, Any]]] = {}
                for status in cursor.fetchall():
                    grid_statuses.setdefault(str(status["band_unit_id"]), []).append(self._normalize(status))
                cursor.execute(
                    "SELECT scene_id,array_agg(load_batch_id ORDER BY load_batch_id) AS source_batch_ids "
                    "FROM load_batch_scenes WHERE scene_id=ANY(%s::text[]) "
                    "AND load_status IN ('succeeded','duplicate') GROUP BY scene_id",
                    (scene_ids,),
                )
                source_batches = {str(row["scene_id"]): list(row["source_batch_ids"] or []) for row in cursor.fetchall()}
                cursor.execute(
                    """SELECT t.source_asset_id,t.band_code
                         FROM partition_publication_targets t
                         JOIN partition_publications p ON p.publication_id=t.publication_id
                        WHERE t.dataset_id=%s AND p.status='active'""",
                    (dataset_id,),
                )
                published_targets = {(str(row["source_asset_id"]), str(row["band_code"])) for row in cursor.fetchall()}
                for scene in items:
                    scene["source_batch_ids"] = source_batches.get(str(scene["scene_id"]), [])
                    scene["eligible_source_batch_ids"] = scene["source_batch_ids"]
                    scene["bands"] = []
                    for band in bands_by_scene.get(str(scene["scene_id"]), []):
                        band["publication_status"] = "active" if (
                            str(band.get("asset_id") or ""), str(band.get("band_code") or "")
                        ) in published_targets else "unpublished"
                        band["grid_statuses"] = grid_statuses.get(str(band.get("band_unit_id") or ""), [])
                        scene["bands"].append(band)
            cursor.execute(f"SELECT COUNT(*) AS total FROM ({sql}) detail_rows", params)
            total = int(cursor.fetchone()["total"])
        return items, total

    def update_metadata(
        self, dataset_id: str, changes: dict[str, Any], *, actor: str,
        expected_updated_at: datetime | str | None = None,
    ) -> dict[str, Any]:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                "SELECT dataset_title,attributes,updated_at FROM datasets WHERE dataset_id=%s FOR UPDATE",
                (dataset_id,),
            )
            before = cursor.fetchone()
            if before is None:
                raise ManagedDatasetNotFound(dataset_id)
            current_updated_at = _parse_timestamp(before.get("updated_at"))
            _require_current_metadata(current_updated_at, expected_updated_at)
            next_updated_at = _next_timestamp(current_updated_at)
            attributes = dict(before.get("attributes") or {})
            audit = list(attributes.get("management_audit") or [])
            before_snapshot = {
                "dataset_title": before["dataset_title"],
                "description": attributes.get("description"),
                "keywords": attributes.get("keywords"),
            }
            audit.append({
                "action": "metadata_update", "changed_by": actor,
                "changed_at": _format_timestamp(next_updated_at),
                "before": before_snapshot, "after": changes,
            })
            if "description" in changes:
                attributes["description"] = changes["description"]
            if "keywords" in changes:
                attributes["keywords"] = changes["keywords"]
            attributes["management_audit"] = audit
            title = changes.get("dataset_title", before["dataset_title"])
            cursor.execute(
                "UPDATE datasets SET dataset_title=%s,attributes=%s,updated_at=%s WHERE dataset_id=%s",
                (title, Jsonb(attributes), next_updated_at, dataset_id),
            )
        return self.get_dataset(dataset_id) or {}

    def update_dataset_asset(
        self, dataset_id: str, source_asset_id: str, changes: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        allowed = {"source_uri", "cog_uri", "checksum"}
        updates = {key: value for key, value in changes.items() if key in allowed and value is not None}
        if not updates:
            raise DatasetManagementConflict("at least one of source_uri/cog_uri/checksum is required")
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("SELECT dataset_id FROM datasets WHERE dataset_id=%s FOR UPDATE", (dataset_id,))
            if cursor.fetchone() is None:
                raise ManagedDatasetNotFound(dataset_id)
            cursor.execute(
                "SELECT sa.scene_id FROM scene_assets sa JOIN scenes s ON s.scene_id=sa.scene_id "
                "WHERE s.dataset_id=%s AND sa.asset_id=%s AND sa.asset_role='data' "
                "ORDER BY sa.scene_id LIMIT 1",
                (dataset_id, source_asset_id),
            )
            if cursor.fetchone() is None:
                raise ManagedSceneNotFound(source_asset_id)
            source_uri = updates.get("source_uri")
            cog_uri = updates.get("cog_uri")
            checksum = updates.get("checksum")
            cursor.execute(
                "UPDATE scene_assets SET source_uri=COALESCE(%s, source_uri), cog_uri=COALESCE(%s, cog_uri), "
                "checksum=COALESCE(%s, checksum) WHERE scene_id IN "
                "(SELECT scene_id FROM scenes WHERE dataset_id=%s) AND asset_id=%s AND asset_role='data'",
                (source_uri, cog_uri, checksum, dataset_id, source_asset_id),
            )
            cursor.execute(
                "UPDATE partition_dataset_assets SET source_uri=COALESCE(%s, source_uri), cog_uri=COALESCE(%s, cog_uri), "
                "checksum=COALESCE(%s, checksum) WHERE dataset_id=%s AND source_asset_id=%s",
                (source_uri, cog_uri, checksum, dataset_id, source_asset_id),
            )
            cursor.execute(
                "SELECT source_asset_id, source_uri, cog_uri, checksum FROM partition_dataset_assets "
                "WHERE dataset_id=%s AND source_asset_id=%s",
                (dataset_id, source_asset_id),
            )
            row = cursor.fetchone()
        return dict(row) if row is not None else {"source_asset_id": source_asset_id, **updates}

    def reassign_scene(
        self, dataset_id: str, scene_id: str, target_dataset_id: str, *, reason: str, actor: str
    ) -> dict[str, Any]:
        audit_id = f"audit-{uuid4()}"
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("SELECT dataset_id FROM scenes WHERE scene_id=%s FOR UPDATE", (scene_id,))
            scene = cursor.fetchone()
            if scene is None or scene["dataset_id"] != dataset_id:
                raise ManagedSceneNotFound(scene_id)
            if dataset_id == target_dataset_id:
                raise DatasetManagementConflict("scene already belongs to the target dataset")
            cursor.execute("SELECT 1 FROM datasets WHERE dataset_id=%s", (target_dataset_id,))
            if cursor.fetchone() is None:
                raise ManagedDatasetNotFound(target_dataset_id)
            cursor.execute(
                "SELECT 1 FROM scenes target JOIN scenes source ON source.scene_id=%s "
                "WHERE target.dataset_id=%s AND target.scene_key=source.scene_key",
                (scene_id, target_dataset_id),
            )
            if cursor.fetchone() is not None:
                raise DatasetManagementConflict("target dataset already contains this scene key")
            cursor.execute("UPDATE scenes SET dataset_id=%s,updated_at=now() WHERE scene_id=%s", (target_dataset_id, scene_id))
            cursor.execute(
                "INSERT INTO scene_dataset_audit (audit_id,scene_id,previous_dataset_id,dataset_id,action,reason,changed_by,attributes) "
                "VALUES (%s,%s,%s,%s,'reassign',%s,%s,'{}'::jsonb) RETURNING *",
                (audit_id, scene_id, dataset_id, target_dataset_id, reason, actor),
            )
            result = self._normalize(cursor.fetchone())
        return result

    def retry_failed_band_ingest(self, dataset_id: str, band_unit_id: str, *, actor: str) -> dict[str, Any]:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                "SELECT irs.ingest_run_id,irs.status FROM ingest_run_scenes irs JOIN ingest_runs ir ON ir.ingest_run_id=irs.ingest_run_id "
                "WHERE ir.dataset_id=%s AND irs.band_unit_ids ? %s ORDER BY irs.updated_at DESC LIMIT 1 FOR UPDATE",
                (dataset_id, band_unit_id),
            )
            row = cursor.fetchone()
            if row is None:
                raise ManagedSceneNotFound(band_unit_id)
            if row["status"] != "failed":
                raise DatasetManagementConflict("only a failed band ingest can be retried")
            cursor.execute(
                "UPDATE ingest_run_scenes SET status='queued',error_message=NULL,updated_at=now(),provenance=provenance || %s "
                "WHERE ingest_run_id=%s AND band_unit_ids ? %s RETURNING *",
                (Jsonb({"retried_by": actor, "retried_at": _now_text()}), row["ingest_run_id"], band_unit_id),
            )
            result = self._normalize(cursor.fetchone())
            cursor.execute("UPDATE ingest_runs SET status='queued',error_message=NULL,completed_at=NULL WHERE ingest_run_id=%s", (row["ingest_run_id"],))
        return result

    def validate_band_grid_deletion(self, dataset_id: str, band_unit_id: str, grid_type: str) -> None:
        if grid_type not in {"geohash", "mgrs", "isea4h"}:
            raise ValueError(f"unsupported grid type: {grid_type}")
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            # 入队前预校验必须是纯只读：后台 delete_band_grid 会在自身事务里复查同样的守卫并持有行锁，
            # 此处若 FOR UPDATE 会被后台删除任务的 scene_bands/status 行锁阻塞直至 statement_timeout（HTTP 500）。
            # openGauss 无 lock_timeout GUC；保留 statement_timeout 兜底避免异常情况下 HTTP 线程长时间等待。
            cursor.execute("SET LOCAL statement_timeout = '15s'")
            cursor.execute(
                """SELECT sb.asset_id AS source_asset_id,sb.band_code,sb.scene_id
                     FROM scene_bands sb JOIN scenes s ON s.scene_id=sb.scene_id
                    WHERE sb.band_unit_id=%s AND s.dataset_id=%s""",
                (band_unit_id, dataset_id),
            )
            band = cursor.fetchone()
            if band is None:
                raise ManagedSceneNotFound(band_unit_id)
            cursor.execute(
                """SELECT partition_status,quality_status,ingest_status
                     FROM partition_data_unit_grid_status
                    WHERE dataset_id=%s AND band_unit_id=%s AND grid_type=%s""",
                (dataset_id, band_unit_id, grid_type),
            )
            statuses = cursor.fetchall()
            if any(row["partition_status"] in {"queued", "running"} for row in statuses):
                raise DatasetManagementConflict("剖分中的格网不能删除")
            if any(row["quality_status"] == "running" for row in statuses):
                raise DatasetManagementConflict("质检中的格网不能删除")
            if any(row["ingest_status"] in {"queued", "running"} for row in statuses):
                raise DatasetManagementConflict("入库中的格网不能删除")
            cursor.execute(
                """SELECT EXISTS (
                         SELECT 1
                           FROM partition_publications p
                          WHERE p.dataset_id=%s
                            AND p.status IN ('publishing','active','withdrawing')
                            AND (
                              NOT EXISTS (
                                SELECT 1 FROM partition_publication_targets all_targets
                                 WHERE all_targets.publication_id=p.publication_id
                              )
                              OR EXISTS (
                                SELECT 1 FROM partition_publication_targets target
                                 WHERE target.publication_id=p.publication_id
                                   AND target.source_asset_id=%s AND target.band_code=%s
                              )
                            )
                       ) AS referenced""",
                (dataset_id, band["source_asset_id"], band["band_code"]),
            )
            if cursor.fetchone()["referenced"]:
                raise DatasetManagementConflict("已发布格网不能直接删除")

    def delete_band_grid(
        self, dataset_id: str, band_unit_id: str, grid_type: str, *, actor: str
    ) -> dict[str, Any]:
        """Delete one band's normalized grid result without touching source assets.

        A logical output version can contain several bands.  Therefore only the
        target band's tile/index rows are removed; shared grid cells are removed
        only when no remaining band references them.  Immutable logical chunks
        are intentionally retained and can be reclaimed by the version cleanup
        workflow later.
        """
        if grid_type not in {"geohash", "mgrs", "isea4h"}:
            raise ValueError(f"unsupported grid type: {grid_type}")
        del actor
        object_uris: set[str] = set()
        affected_versions: set[str] = set()
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            # 单个删除事务最长运行 120s；超时后由连接上下文回滚释放全部行锁，杜绝小时级持锁。
            cursor.execute("SET LOCAL statement_timeout = '120s'")
            cursor.execute(
                """SELECT sb.asset_id AS source_asset_id,sb.band_code,sb.scene_id
                     FROM scene_bands sb JOIN scenes s ON s.scene_id=sb.scene_id
                    WHERE sb.band_unit_id=%s AND s.dataset_id=%s
                    FOR UPDATE""",
                (band_unit_id, dataset_id),
            )
            band = cursor.fetchone()
            if band is None:
                raise ManagedSceneNotFound(band_unit_id)
            source_asset_id = str(band["source_asset_id"])
            band_code = str(band["band_code"])

            cursor.execute(
                """SELECT output_version,partition_status,quality_status,ingest_status
                     FROM partition_data_unit_grid_status
                    WHERE dataset_id=%s AND band_unit_id=%s AND grid_type=%s
                    FOR UPDATE""",
                (dataset_id, band_unit_id, grid_type),
            )
            statuses = cursor.fetchall()
            if any(row["partition_status"] in {"queued", "running"} for row in statuses):
                raise DatasetManagementConflict("剖分中的格网不能删除")
            if any(row["quality_status"] == "running" for row in statuses):
                raise DatasetManagementConflict("质检中的格网不能删除")
            if any(row["ingest_status"] in {"queued", "running"} for row in statuses):
                raise DatasetManagementConflict("入库中的格网不能删除")
            affected_versions.update(
                str(row["output_version"]) for row in statuses if row.get("output_version")
            )

            cursor.execute(
                """SELECT EXISTS (
                         SELECT 1
                           FROM partition_publications p
                          WHERE p.dataset_id=%s
                            AND p.status IN ('publishing','active','withdrawing')
                            AND (
                              NOT EXISTS (
                                SELECT 1 FROM partition_publication_targets all_targets
                                 WHERE all_targets.publication_id=p.publication_id
                              )
                              OR EXISTS (
                                SELECT 1 FROM partition_publication_targets target
                                 WHERE target.publication_id=p.publication_id
                                   AND target.source_asset_id=%s AND target.band_code=%s
                              )
                            )
                       ) AS referenced""",
                (dataset_id, source_asset_id, band_code),
            )
            if cursor.fetchone()["referenced"]:
                raise DatasetManagementConflict("已发布格网不能直接删除")

            cursor.execute(
                """SELECT output_id,output_version,tile_uri
                     FROM partition_tiles
                    WHERE dataset_id=%s AND source_asset_id=%s AND band_code=%s AND grid_type=%s
                    FOR UPDATE""",
                (dataset_id, source_asset_id, band_code, grid_type),
            )
            tile_rows = cursor.fetchall()
            tile_ids = [str(row["output_id"]) for row in tile_rows]
            affected_versions.update(str(row["output_version"]) for row in tile_rows if row.get("output_version"))
            object_uris.update(
                str(row["tile_uri"]) for row in tile_rows
                if _owned_partition_object(row.get("tile_uri"), dataset_id)
            )

            cursor.execute(
                """SELECT output_id,output_version,value_ref_uri
                     FROM partition_indexes
                    WHERE dataset_id=%s AND source_asset_id=%s AND band_code=%s AND grid_type=%s
                    FOR UPDATE""",
                (dataset_id, source_asset_id, band_code, grid_type),
            )
            index_rows = cursor.fetchall()
            index_ids = [str(row["output_id"]) for row in index_rows]
            affected_versions.update(str(row["output_version"]) for row in index_rows if row.get("output_version"))

            deleted_ingest_records = 0
            ingest_run_ids: set[str] = set()
            if affected_versions:
                # 先锁父表 ingest_runs 再锁子表 ingest_run_scenes（固定排序），与 ingest_repository._lock_run
                # （ingest_runs -> ingest_run_scenes）保持同一加锁顺序，消除 AB-BA 互等。
                cursor.execute(
                    """SELECT ir.ingest_run_id FROM ingest_runs ir
                        WHERE ir.dataset_id=%s AND ir.ingest_run_id IN (
                              SELECT irs.ingest_run_id FROM ingest_run_scenes irs
                               WHERE irs.scene_id=%s AND irs.output_version = ANY(%s::text[]))
                        ORDER BY ir.ingest_run_id FOR UPDATE""",
                    (dataset_id, band["scene_id"], sorted(affected_versions)),
                )
                cursor.fetchall()
                cursor.execute(
                    """SELECT irs.ingest_run_id,irs.scene_id,irs.output_version,irs.band_unit_ids
                         FROM ingest_run_scenes irs
                         JOIN ingest_runs ir ON ir.ingest_run_id=irs.ingest_run_id
                        WHERE ir.dataset_id=%s AND irs.scene_id=%s
                          AND irs.output_version = ANY(%s::text[])
                          AND (irs.band_unit_ids ? %s
                               OR jsonb_array_length(COALESCE(irs.band_unit_ids,'[]'::jsonb))=0)
                        FOR UPDATE""",
                    (dataset_id, band["scene_id"], sorted(affected_versions), band_unit_id),
                )
                ingest_rows = cursor.fetchall()
                all_scene_band_ids: tuple[str, ...] | None = None
                for ingest_row in ingest_rows:
                    ingest_run_ids.add(str(ingest_row["ingest_run_id"]))
                    raw_band_ids = ingest_row.get("band_unit_ids") or []
                    if isinstance(raw_band_ids, str):
                        raw_band_ids = [raw_band_ids]
                    selected_band_ids = [str(value) for value in raw_band_ids]
                    if not selected_band_ids:
                        if all_scene_band_ids is None:
                            cursor.execute(
                                "SELECT band_unit_id FROM scene_bands WHERE scene_id=%s ORDER BY band_unit_id",
                                (band["scene_id"],),
                            )
                            all_scene_band_ids = tuple(str(row["band_unit_id"]) for row in cursor.fetchall())
                        selected_band_ids = list(all_scene_band_ids)
                    remaining_band_ids = [value for value in selected_band_ids if value != band_unit_id]
                    if remaining_band_ids:
                        cursor.execute(
                            "UPDATE ingest_run_scenes SET band_unit_ids=%s,updated_at=now() "
                            "WHERE ingest_run_id=%s AND scene_id=%s",
                            (Jsonb(remaining_band_ids), ingest_row["ingest_run_id"], ingest_row["scene_id"]),
                        )
                    else:
                        cursor.execute(
                            "DELETE FROM ingest_run_scenes WHERE ingest_run_id=%s AND scene_id=%s",
                            (ingest_row["ingest_run_id"], ingest_row["scene_id"]),
                        )
                        deleted_ingest_records += cursor.rowcount
                for ingest_run_id in ingest_run_ids:
                    cursor.execute(
                        "SELECT 1 FROM ingest_run_scenes WHERE ingest_run_id=%s LIMIT 1",
                        (ingest_run_id,),
                    )
                    if cursor.fetchone() is None:
                        cursor.execute("DELETE FROM ingest_runs WHERE ingest_run_id=%s", (ingest_run_id,))

            quality_output_ids = sorted(set(tile_ids) | set(index_ids))
            if quality_output_ids:
                cursor.execute(
                    """DELETE FROM partition_quality_errors
                       WHERE dataset_id=%s
                         AND (output_id = ANY(%s::text[]) OR tile_id = ANY(%s::text[]) OR index_id = ANY(%s::text[]))""",
                    (dataset_id, quality_output_ids, quality_output_ids, quality_output_ids),
                )

            cursor.execute(
                """DELETE FROM partition_indexes
                       WHERE dataset_id=%s AND grid_type=%s
                         AND ((source_asset_id=%s AND band_code=%s) OR tile_output_id = ANY(%s::text[]))""",
                (dataset_id, grid_type, source_asset_id, band_code, tile_ids or ["__none__"]),
            )
            deleted_indexes = cursor.rowcount
            cursor.execute(
                """DELETE FROM partition_tiles
                       WHERE dataset_id=%s AND source_asset_id=%s AND band_code=%s AND grid_type=%s""",
                (dataset_id, source_asset_id, band_code, grid_type),
            )
            deleted_tiles = cursor.rowcount

            deleted_ingest_rows_by_table = self._delete_band_ingest_rows(
                cursor, dataset_id, band_unit_id, affected_versions, object_uris
            )

            deleted_grid_cells = 0
            for output_version in sorted(affected_versions):
                deleted_grid_cells += self._recount_and_prune_grid_cells(
                    cursor, dataset_id, output_version, grid_type
                )

            if affected_versions:
                versions = sorted(affected_versions)
                cursor.execute(
                    """UPDATE partition_output_versions o SET
                             tile_count=(SELECT count(*) FROM partition_tiles t WHERE t.dataset_id=o.dataset_id AND t.output_version=o.output_version),
                             index_count=(SELECT count(*) FROM partition_indexes i WHERE i.dataset_id=o.dataset_id AND i.output_version=o.output_version),
                             grid_cell_count=(SELECT count(*) FROM partition_grid_cells g WHERE g.dataset_id=o.dataset_id AND g.output_version=o.output_version),
                             counts=COALESCE(o.counts,'{}'::jsonb) || json_build_object(
                               'tiles',(SELECT count(*) FROM partition_tiles t WHERE t.dataset_id=o.dataset_id AND t.output_version=o.output_version),
                               'indexes',(SELECT count(*) FROM partition_indexes i WHERE i.dataset_id=o.dataset_id AND i.output_version=o.output_version),
                               'grid_cells',(SELECT count(*) FROM partition_grid_cells g WHERE g.dataset_id=o.dataset_id AND g.output_version=o.output_version)
                             )::jsonb
                       WHERE o.dataset_id=%s AND o.output_version = ANY(%s::text[])""",
                    (dataset_id, versions),
                )

            cursor.execute(
                """DELETE FROM partition_data_unit_grid_status
                       WHERE dataset_id=%s AND band_unit_id=%s AND grid_type=%s""",
                (dataset_id, band_unit_id, grid_type),
            )
            deleted_statuses = cursor.rowcount

            cursor.execute(
                "SELECT current_output_version FROM partition_datasets WHERE dataset_id=%s FOR UPDATE",
                (dataset_id,),
            )
            current_row = cursor.fetchone()
            current_version = None if current_row is None else current_row.get("current_output_version")
            if current_version and str(current_version) in affected_versions:
                cursor.execute(
                    """SELECT EXISTS (
                             SELECT 1 FROM partition_tiles WHERE dataset_id=%s AND output_version=%s
                             UNION ALL SELECT 1 FROM partition_indexes WHERE dataset_id=%s AND output_version=%s
                             UNION ALL SELECT 1 FROM partition_grid_cells WHERE dataset_id=%s AND output_version=%s
                           ) AS has_rows""",
                    (dataset_id, current_version, dataset_id, current_version, dataset_id, current_version),
                )
                has_rows = bool(cursor.fetchone()["has_rows"])
                if has_rows:
                    cursor.execute(
                        """UPDATE partition_datasets SET quality_status='pending',current_quality_run_id=NULL,
                               quality_error_count=0,quality_warning_count=0,updated_at=now()
                           WHERE dataset_id=%s""",
                        (dataset_id,),
                    )
                else:
                    cursor.execute(
                        """UPDATE partition_output_versions SET status='superseded'
                           WHERE dataset_id=%s AND output_version=%s AND status='completed'""",
                        (dataset_id, current_version),
                    )
                    cursor.execute(
                        """UPDATE partition_datasets SET current_output_version=NULL,partition_status='pending',
                               partition_completed_at=NULL,quality_status='pending',current_quality_run_id=NULL,
                               quality_error_count=0,quality_warning_count=0,updated_at=now()
                           WHERE dataset_id=%s""",
                        (dataset_id,),
                    )
                    cursor.execute(
                        "UPDATE datasets SET current_output_version=NULL,updated_at=now() WHERE dataset_id=%s",
                        (dataset_id,),
                    )

            # 只允许清理本数据集版本目录下自有的生成对象（remove_objects 只接受 partition/ 前缀下的配置桶键）。
            candidate_uris = sorted(
                uri for uri in object_uris if _owned_partition_object(uri, dataset_id)
            )
            object_uris.intersection_update(candidate_uris)
            if candidate_uris:
                # tile_uri / value_ref_uri 均无索引，原逐 URI EXISTS 每次全表扫两张 239 万行表（实测 6.72s/URI），
                # 数千 URI 在单事务内扫描数小时并持锁。改为临时表一次批量求仍被引用的集合。
                tmp_uris = f"tmp_del_uris_{uuid4().hex[:8]}"
                try:
                    cursor.execute(f"CREATE TEMP TABLE {tmp_uris} (uri text PRIMARY KEY)")
                    with cursor.copy(f"COPY {tmp_uris} (uri) FROM STDIN") as copy:
                        for uri in candidate_uris:
                            copy.write_row((uri,))
                    cursor.execute(
                        f"""SELECT u.uri FROM {tmp_uris} u
                            WHERE EXISTS (SELECT 1 FROM partition_tiles t WHERE t.tile_uri=u.uri)
                               OR EXISTS (SELECT 1 FROM partition_indexes i WHERE i.value_ref_uri=u.uri)"""
                    )
                    referenced_uris = {str(row["uri"]) for row in cursor.fetchall()}
                    # 仍被其它保留记录引用的对象不能删；无人引用的孤儿对象才交给 remove_objects 清理。
                    for uri in candidate_uris:
                        if uri in referenced_uris:
                            object_uris.discard(uri)
                finally:
                    try:
                        cursor.execute(f"DROP TABLE IF EXISTS {tmp_uris}")
                    except Exception:
                        pass

            object_cleanup_id = None
            if object_uris:
                object_cleanup_id = f"cleanup-{uuid4()}"
                cursor.execute("SELECT attributes FROM datasets WHERE dataset_id=%s FOR UPDATE", (dataset_id,))
                dataset_row = cursor.fetchone()
                if dataset_row is None:
                    raise ManagedDatasetNotFound(dataset_id)
                attributes = dict(dataset_row.get("attributes") or {})
                pending = list(attributes.get("object_cleanup_pending") or [])
                pending.append({
                    "cleanup_id": object_cleanup_id,
                    "status": "pending",
                    "object_uris": sorted(object_uris),
                    "created_at": _now_text(),
                })
                attributes["object_cleanup_pending"] = pending
                cursor.execute(
                    "UPDATE datasets SET attributes=%s,updated_at=now() WHERE dataset_id=%s",
                    (Jsonb(attributes), dataset_id),
                )

            return {
                "dataset_id": dataset_id,
                "band_unit_id": band_unit_id,
                "grid_type": grid_type,
                "deleted_statuses": deleted_statuses,
                "deleted_tiles": deleted_tiles,
                "deleted_indexes": deleted_indexes,
                "deleted_grid_cells": deleted_grid_cells,
                "deleted_ingest_records": deleted_ingest_records,
                "deleted_ingest_rows": sum(deleted_ingest_rows_by_table.values()),
                "deleted_ingest_rows_by_table": deleted_ingest_rows_by_table,
                "affected_output_versions": sorted(affected_versions),
                "object_uris": sorted(object_uris),
                "object_cleanup_id": object_cleanup_id,
            }

    @staticmethod
    def _delete_band_ingest_rows(
        cursor: Any,
        dataset_id: str,
        band_unit_id: str,
        affected_versions: set[str],
        object_uris: set[str],
    ) -> dict[str, int]:
        """Remove this band's rows in the ``rs_*`` ingest tables within the deletion transaction.

        ``delete_band_grid`` previously deleted only ``ingest_runs`` / ``ingest_run_scenes``,
        leaving ``rs_cube_cell_fact`` (and ``rs_entity_tile_asset`` / carbon facts) behind so
        data services could still serve deleted tiles.  ``run_id`` is
        ``make_ingest_job_id(dataset_id, output_version, band_unit_id)`` (see ``ingest_worker``),
        which is unique per band and cannot touch another band's facts in a shared version.
        Tables without a ``dataset`` column are filtered by ``run_id`` only; tables carrying
        ``dataset`` are additionally scoped by ``dataset = %s``.  Missing tables are skipped.
        """
        versions = sorted({str(value) for value in affected_versions if value})
        job_ids = sorted({make_ingest_job_id(dataset_id, version, band_unit_id) for version in versions})
        if not job_ids:
            return {}

        candidate_specs: list[tuple[str, str, tuple[Any, ...], str | None]] = [
            ("rs_cube_cell_fact", "run_id = ANY(%s::text[])", (job_ids,), "value_ref_uri"),
            ("rs_carbon_observation_fact", "run_id = ANY(%s::text[])", (job_ids,), None),
            ("rs_entity_tile_asset", "dataset = %s AND run_id = ANY(%s::text[])", (dataset_id, job_ids), "tile_uri"),
            ("rs_raw_scene_asset", "dataset = %s AND run_id = ANY(%s::text[])", (dataset_id, job_ids), "raw_cog_uri"),
            ("rs_product_cell_fact", "dataset = %s AND run_id = ANY(%s::text[])", (dataset_id, job_ids), None),
            ("rs_product_asset", "dataset = %s AND run_id = ANY(%s::text[])", (dataset_id, job_ids), "cog_uri"),
            ("rs_ingest_job", "job_id = ANY(%s::text[])", (job_ids,), None),
        ]
        table_names = sorted({spec[0] for spec in candidate_specs})
        cursor.execute(
            """SELECT c.relname FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE c.relname = ANY(%s::text[])
                 AND c.relkind IN ('r', 'p')
                 AND n.nspname = ANY(current_schemas(false))""",
            (table_names,),
        )
        known_tables: set[str] = set()
        for row in cursor.fetchall():
            value = row.get("relname") if isinstance(row, dict) else row[0]
            if value is not None:
                known_tables.add(str(value))

        deleted_by_table: dict[str, int] = {}
        for table, predicate, params, uri_column in candidate_specs:
            if table not in known_tables:
                continue
            if uri_column:
                cursor.execute(
                    f"SELECT {uri_column} FROM {table} WHERE {predicate}",
                    params,
                )
                for row in cursor.fetchall():
                    value = row.get(uri_column) if isinstance(row, dict) else row[0]
                    if _owned_partition_object(value, dataset_id):
                        object_uris.add(str(value))
            cursor.execute(f"DELETE FROM {table} WHERE {predicate}", params)
            deleted_by_table[table] = max(int(cursor.rowcount or 0), 0)
        return deleted_by_table

    @staticmethod
    def _recount_and_prune_grid_cells(cursor: Any, dataset_id: str, output_version: str, grid_type: str) -> int:
        """Recount shared grid cells via grouped aggregates and prune/update by PK.

        The former per-cell correlated count subqueries (``IS NOT DISTINCT FROM`` plus non-prefix
        ``space_code`` index columns) cost ~245 ms per cell and locked every band's shared cells for
        hours. Python dict keys keep exact ``None`` vs string topology semantics without SQL NULL-join
        traps; only changed cells are updated and only true orphans (both counts zero) are deleted.
        """
        cursor.execute(
            """SELECT space_code,topology_code,grid_level,count(*) AS cnt FROM partition_tiles
                WHERE dataset_id=%s AND output_version=%s AND grid_type=%s
                GROUP BY space_code,topology_code,grid_level""",
            (dataset_id, output_version, grid_type),
        )
        tile_counts = {(r["space_code"], r["topology_code"], r["grid_level"]): int(r["cnt"]) for r in cursor.fetchall()}
        cursor.execute(
            """SELECT space_code,topology_code,grid_level,count(*) AS cnt FROM partition_indexes
                WHERE dataset_id=%s AND output_version=%s AND grid_type=%s
                GROUP BY space_code,topology_code,grid_level""",
            (dataset_id, output_version, grid_type),
        )
        index_counts = {(r["space_code"], r["topology_code"], r["grid_level"]): int(r["cnt"]) for r in cursor.fetchall()}
        # FOR UPDATE 先把本版本共享格网行锁住：两个共享 output_version 的并发删除在此串行，
        # 后拿锁的事务在后续聚合语句（READ COMMITTED 逐语句快照）中读到前者已提交的最新计数，避免按过期快照误删/误写。
        cursor.execute(
            """SELECT output_id,space_code,topology_code,grid_level,tile_count,index_count
                 FROM partition_grid_cells
                WHERE dataset_id=%s AND output_version=%s AND grid_type=%s
                FOR UPDATE""",
            (dataset_id, output_version, grid_type),
        )
        orphan_ids: list[str] = []
        changed: list[tuple[str, int, int]] = []
        for row in cursor.fetchall():
            key = (row["space_code"], row["topology_code"], row["grid_level"])
            new_tc = tile_counts.get(key, 0)
            new_ic = index_counts.get(key, 0)
            oid = str(row["output_id"])
            if new_tc == 0 and new_ic == 0:
                orphan_ids.append(oid)
            elif int(row["tile_count"] or 0) != new_tc or int(row["index_count"] or 0) != new_ic:
                changed.append((oid, new_tc, new_ic))

        if not orphan_ids and not changed:
            return 0

        suffix = uuid4().hex[:8]
        tmp_del = f"tmp_gc_del_{suffix}"
        tmp_upd = f"tmp_gc_upd_{suffix}"
        try:
            if orphan_ids:
                cursor.execute(f"CREATE TEMP TABLE {tmp_del} (output_id text PRIMARY KEY)")
                with cursor.copy(f"COPY {tmp_del} (output_id) FROM STDIN") as copy:
                    for oid in orphan_ids:
                        copy.write_row((oid,))
            if changed:
                cursor.execute(
                    f"CREATE TEMP TABLE {tmp_upd} (output_id text PRIMARY KEY,tile_count integer,index_count integer)"
                )
                with cursor.copy(f"COPY {tmp_upd} (output_id,tile_count,index_count) FROM STDIN") as copy:
                    for item in changed:
                        copy.write_row(item)
            if changed:
                cursor.execute(
                    f"""UPDATE partition_grid_cells g SET tile_count=u.tile_count,index_count=u.index_count
                         FROM {tmp_upd} u WHERE g.output_id=u.output_id"""
                )
            if orphan_ids:
                cursor.execute(
                    f"DELETE FROM partition_grid_cells g USING {tmp_del} d WHERE g.output_id=d.output_id"
                )
            return len(orphan_ids)
        finally:
            for table_name in (tmp_del, tmp_upd):
                try:
                    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
                except Exception:
                    pass

    def record_object_cleanup_pending(
        self, dataset_id: str, object_uris: tuple[str, ...], *, error: str | None, actor: str
    ) -> None:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("SELECT attributes FROM datasets WHERE dataset_id=%s FOR UPDATE", (dataset_id,))
            row = cursor.fetchone()
            if row is None:
                raise ManagedDatasetNotFound(dataset_id)
            attributes = dict(row.get("attributes") or {})
            pending = list(attributes.get("object_cleanup_pending") or [])
            pending.append({
                "object_uris": list(object_uris),
                "error": error,
                "actor": actor,
                "created_at": _now_text(),
            })
            attributes["object_cleanup_pending"] = pending
            cursor.execute(
                "UPDATE datasets SET attributes=%s,updated_at=now() WHERE dataset_id=%s",
                (Jsonb(attributes), dataset_id),
            )

    def mark_object_cleanup_complete(
        self, dataset_id: str, cleanup_id: str, *, actor: str
    ) -> None:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("SELECT attributes FROM datasets WHERE dataset_id=%s FOR UPDATE", (dataset_id,))
            row = cursor.fetchone()
            if row is None:
                raise ManagedDatasetNotFound(dataset_id)
            attributes = dict(row.get("attributes") or {})
            pending = list(attributes.get("object_cleanup_pending") or [])
            found = False
            for record in pending:
                if str(record.get("cleanup_id") or "") != cleanup_id:
                    continue
                record["status"] = "completed"
                record["completed_by"] = actor
                record["completed_at"] = _now_text()
                found = True
                break
            if not found:
                raise DatasetManagementConflict(f"unknown object cleanup record: {cleanup_id}")
            attributes["object_cleanup_pending"] = pending
            cursor.execute(
                "UPDATE datasets SET attributes=%s,updated_at=now() WHERE dataset_id=%s",
                (Jsonb(attributes), dataset_id),
            )

    def archive_dataset(self, dataset_id: str, *, reason: str, actor: str) -> dict[str, Any]:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("SELECT attributes,status FROM datasets WHERE dataset_id=%s FOR UPDATE", (dataset_id,))
            row = cursor.fetchone()
            if row is None:
                raise ManagedDatasetNotFound(dataset_id)
            if row["status"] != "archived":
                attributes = dict(row.get("attributes") or {})
                audit = list(attributes.get("management_audit") or [])
                audit.append({"action": "archive", "reason": reason, "changed_by": actor, "changed_at": _now_text(), "physical_data_deleted": False})
                attributes["management_audit"] = audit
                cursor.execute("UPDATE datasets SET status='archived',attributes=%s,updated_at=now() WHERE dataset_id=%s", (Jsonb(attributes), dataset_id))
        return self.get_dataset(dataset_id) or {}

    def delete_dataset(self, dataset_id: str, *, actor: str) -> dict[str, Any]:
        """Delete a dataset and all owned scene, partition, quality and load data.

        The chain is described as a plan and then executed in committed batches,
        so a large dataset can no longer hold one long transaction (and the
        database) hostage: measured 790 s before this change (2026-09-19).
        Source objects are never touched -- only generated objects below
        ``partition/{dataset_id}/versions/`` are handed to object cleanup.
        """
        with self._connection() as connection:
            plan, object_uris = self._build_plan(connection, dataset_id, actor, collect_object_uris=True)
            outcome = execute_deletion_plan(connection, plan)
        return deletion_result(plan, outcome, object_uris=object_uris, actor=actor)

    def request_dataset_deletion(
        self, dataset_id: str, *, actor: str, deletion_id: str
    ) -> dict[str, Any]:
        """Validate a deletion, record its plan, and leave execution to the worker."""
        with self._connection() as connection:
            active = self._active_dataset_deletion(connection, dataset_id)
            if active is not None:
                raise DatasetManagementConflict(
                    "数据集已有进行中的删除任务（deletion_id=%s, status=%s）"
                    % (active["deletion_id"], active["status"])
                )
            plan, _ = self._build_plan(connection, dataset_id, actor, collect_object_uris=False)
            with connection.cursor(row_factory=dict_row) as cursor:
                cursor.execute(
                    f"""INSERT INTO dataset_deletion_runs
                          (deletion_id, dataset_id, dataset_title, status, requested_by, plan)
                        VALUES (%s, %s, %s, 'queued', %s, %s)
                        RETURNING {DELETION_COLUMN_LIST}""",
                    (deletion_id, dataset_id, plan.dataset_title, actor, Jsonb(plan.to_json())),
                )
                row = cursor.fetchone()
            connection.commit()
        if row is None:  # pragma: no cover - INSERT ... RETURNING always returns
            raise DatasetManagementConflict("删除任务未能登记")
        return deletion_record(row)

    @staticmethod
    def _build_plan(
        connection: Any, dataset_id: str, actor: str, *, collect_object_uris: bool
    ) -> tuple[DeletionPlan, list[str]]:
        try:
            return build_deletion_plan(
                connection,
                dataset_id=dataset_id,
                actor=actor,
                collect_object_uris=collect_object_uris,
            )
        except DatasetDeletionRejected as exc:
            raise translate_deletion_rejection(exc) from exc

    def _active_dataset_deletion(self, connection: Any, dataset_id: str) -> dict[str, Any] | None:
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                """SELECT deletion_id, status FROM dataset_deletion_runs
                    WHERE dataset_id=%s AND status IN ('queued','running')
                    ORDER BY requested_at DESC LIMIT 1""",
                (dataset_id,),
            )
            return cursor.fetchone()

    def get_dataset_deletion(self, deletion_id: str) -> dict[str, Any] | None:
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                f"SELECT {DELETION_COLUMN_LIST} FROM dataset_deletion_runs WHERE deletion_id=%s",
                (deletion_id,),
            )
            row = cursor.fetchone()
        return deletion_record(row) if row else None

    def list_dataset_deletions(
        self, *, page: int = 1, page_size: int = 20, status: str | None = None
    ) -> dict[str, Any]:
        page = max(1, int(page))
        page_size = max(1, min(int(page_size), 200))
        where = ""
        params: list[Any] = []
        if status:
            where = " WHERE status=%s"
            params.append(status)
        with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("SELECT count(*) AS total FROM dataset_deletion_runs" + where, tuple(params))
            total = int(cursor.fetchone()["total"])
            cursor.execute(
                f"SELECT {DELETION_COLUMN_LIST} FROM dataset_deletion_runs{where}"
                " ORDER BY requested_at DESC, deletion_id DESC LIMIT %s OFFSET %s",
                (*params, page_size, (page - 1) * page_size),
            )
            rows = cursor.fetchall()
        return {
            "items": [deletion_record(row) for row in rows],
            "total": total,
            "page": page,
            "page_size": page_size,
        }

    @staticmethod
    def _overview_sql(where: str) -> str:
        return f"""
            SELECT d.dataset_id,d.dataset_code,d.dataset_title,d.data_type,d.product_type,d.status,
                   COALESCE((SELECT pd0.current_output_version FROM partition_datasets pd0 WHERE pd0.dataset_id=d.dataset_id), d.current_output_version) AS current_output_version,
                   d.attributes->>'description' AS description,d.attributes->'keywords' AS keywords,
                   COALESCE(
                     CASE WHEN count(s.bbox) FILTER (WHERE jsonb_typeof(s.bbox)='array') > 0 THEN json_build_array(
                       min(CASE WHEN jsonb_typeof(s.bbox)='array' THEN (s.bbox->>0)::numeric END),
                       min(CASE WHEN jsonb_typeof(s.bbox)='array' THEN (s.bbox->>1)::numeric END),
                       max(CASE WHEN jsonb_typeof(s.bbox)='array' THEN (s.bbox->>2)::numeric END),
                       max(CASE WHEN jsonb_typeof(s.bbox)='array' THEN (s.bbox->>3)::numeric END)
                     )::jsonb END, d.attributes->'spatial_extent'
                   ) AS spatial_extent,d.created_at,d.updated_at,(d.status='archived') AS archived,
                   count(s.scene_id) AS scene_count,min(s.acquisition_time) AS time_start,max(s.acquisition_time) AS time_end,
                   min(s.resolution_native) AS resolution_native,min(s.resolution_unit) AS resolution_unit,
                   min(s.resolution_m) AS resolution_m,
                   count(s.scene_id) FILTER (WHERE s.status='available') AS ready_scene_count,
                   count(s.scene_id) FILTER (WHERE s.status='failed') AS failed_scene_count,
                   COALESCE((
                     SELECT json_build_object(
                       'geohash',json_build_object(
                         'partition',count(*) FILTER (WHERE g.grid_type='geohash' AND g.partition_status='completed'),
                         'quality',count(*) FILTER (WHERE g.grid_type='geohash' AND g.quality_status IN ('pass','warn')),
                         'ingest',count(*) FILTER (WHERE g.grid_type='geohash' AND g.ingest_status='completed'),
                         'total',count(DISTINCT sb.band_unit_id)),
                       'mgrs',json_build_object(
                         'partition',count(*) FILTER (WHERE g.grid_type='mgrs' AND g.partition_status='completed'),
                         'quality',count(*) FILTER (WHERE g.grid_type='mgrs' AND g.quality_status IN ('pass','warn')),
                         'ingest',count(*) FILTER (WHERE g.grid_type='mgrs' AND g.ingest_status='completed'),
                         'total',count(DISTINCT sb.band_unit_id)),
                       'isea4h',json_build_object(
                         'partition',count(*) FILTER (WHERE g.grid_type='isea4h' AND g.partition_status='completed'),
                         'quality',count(*) FILTER (WHERE g.grid_type='isea4h' AND g.quality_status IN ('pass','warn')),
                         'ingest',count(*) FILTER (WHERE g.grid_type='isea4h' AND g.ingest_status='completed'),
                         'total',count(DISTINCT sb.band_unit_id))
                     )::jsonb
                     FROM scene_bands sb JOIN scene_assets sa ON sa.scene_id=sb.scene_id AND sa.asset_id=sb.asset_id
                     JOIN scenes gs ON gs.scene_id=sb.scene_id
                     LEFT JOIN partition_data_unit_grid_status g ON g.band_unit_id=sb.band_unit_id
                     WHERE gs.dataset_id=d.dataset_id AND sa.asset_role='data'
                   ),'{{}}'::jsonb) AS grid_summary,
                   COALESCE((SELECT ir.status FROM ingest_runs ir
                              WHERE ir.dataset_id=d.dataset_id
                                AND EXISTS (SELECT 1 FROM partition_datasets pd1
                                            WHERE pd1.dataset_id=d.dataset_id AND pd1.current_output_version IS NOT NULL
                                              AND EXISTS (SELECT 1 FROM ingest_run_scenes irs
                                                          WHERE irs.ingest_run_id=ir.ingest_run_id
                                                            AND irs.output_version=pd1.current_output_version))
                               ORDER BY ir.created_at DESC, ir.ingest_run_id DESC LIMIT 1),'pending') AS ingest_status,
                    COALESCE((SELECT pd.quality_status FROM partition_datasets pd WHERE pd.dataset_id=d.dataset_id),'pending') AS quality_status,
                    COALESCE((SELECT pp.status FROM partition_publications pp WHERE pp.dataset_id=d.dataset_id ORDER BY pp.requested_at DESC, pp.publication_id DESC LIMIT 1),'unpublished') AS publish_status,
                   COALESCE((
                     SELECT json_agg(DISTINCT s.attributes->>'product_family')::jsonb
                     FROM scenes s WHERE s.dataset_id=d.dataset_id AND s.attributes ? 'product_family'
                   ),'[]'::jsonb) AS product_families
            FROM datasets d LEFT JOIN scenes s ON s.dataset_id=d.dataset_id
            WHERE ({where or 'TRUE'}) AND {OpenGaussDatasetManagementRepository._canonical_dataset_filter('d')}
            GROUP BY d.dataset_id
        """

    @staticmethod
    def _canonical_dataset_filter(alias: str) -> str:
        return "TRUE"

    @staticmethod
    def _visibility_filter(viewer_role: str | None) -> tuple[str, tuple[Any, ...]]:
        if viewer_role is None or is_admin_role(viewer_role):
            return "", ()
        role = canonical_viewer_role(viewer_role)
        return "NOT EXISTS (SELECT 1 FROM dataset_role_restrictions dr WHERE dr.dataset_id=d.dataset_id AND dr.role=%s)", (role,)

    @staticmethod
    def _filters(query: ManagedDatasetQuery) -> tuple[str, tuple[Any, ...]]:
        clauses: list[str] = []
        params: list[Any] = []
        if query.keyword:
            clauses.append("(d.dataset_id ILIKE %s OR d.dataset_code ILIKE %s OR d.dataset_title ILIKE %s OR d.attributes::text ILIKE %s)")
            params.extend([f"%{query.keyword}%"] * 4)
        for column, value in (("d.data_type", query.data_type), ("d.product_type", query.product_type)):
            if value:
                clauses.append(f"{column}=%s")
                params.append(value)
        if query.archived is not None:
            clauses.append("d.status " + ("=" if query.archived else "<>") + " 'archived'")
        if query.time_start:
            clauses.append("EXISTS (SELECT 1 FROM scenes fs WHERE fs.dataset_id=d.dataset_id AND fs.acquisition_time >= %s)")
            params.append(query.time_start)
        if query.time_end:
            clauses.append("EXISTS (SELECT 1 FROM scenes fs WHERE fs.dataset_id=d.dataset_id AND fs.acquisition_time <= %s)")
            params.append(query.time_end)
        if query.ingest_status:
            clauses.append("COALESCE((SELECT ir.status FROM ingest_runs ir WHERE ir.dataset_id=d.dataset_id ORDER BY ir.created_at DESC, ir.ingest_run_id DESC LIMIT 1),'pending')=%s")
            params.append(query.ingest_status)
        if query.quality_status:
            clauses.append("COALESCE((SELECT pd.quality_status FROM partition_datasets pd WHERE pd.dataset_id=d.dataset_id),'pending')=%s")
            params.append(query.quality_status)
        if query.publish_status:
            clauses.append("COALESCE((SELECT pp.status FROM partition_publications pp WHERE pp.dataset_id=d.dataset_id ORDER BY pp.requested_at DESC, pp.publication_id DESC LIMIT 1),'unpublished')=%s")
            params.append(query.publish_status)
        return " AND ".join(clauses), tuple(params)

    @staticmethod
    def _detail_sql(detail: str, dataset_id: str) -> tuple[str, tuple[Any, ...]]:
        provenance = [
            "SELECT 'load_batch' AS relation_type,lbs.load_batch_id AS relation_id,lbs.scene_id,lbs.load_status AS status,lbs.created_at,lbs.attributes FROM load_batch_scenes lbs JOIN scenes s ON s.scene_id=lbs.scene_id WHERE s.dataset_id=%s",
            "SELECT 'partition_run',prs.partition_run_id,prs.scene_id,prs.status,prs.created_at,prs.grid_config FROM partition_run_scenes prs WHERE prs.dataset_id=%s",
            "SELECT 'ingest_run',irs.ingest_run_id,irs.scene_id,irs.status,irs.created_at,irs.provenance FROM ingest_run_scenes irs JOIN ingest_runs ir ON ir.ingest_run_id=irs.ingest_run_id WHERE ir.dataset_id=%s",
            "SELECT 'scene_reassignment',a.audit_id,a.scene_id,a.action,a.changed_at,a.attributes FROM scene_dataset_audit a WHERE a.dataset_id=%s OR a.previous_dataset_id=%s",
            "SELECT 'dataset_audit',audit->>'changed_at',NULL,audit->>'action',(audit->>'changed_at')::timestamptz,audit FROM datasets d CROSS JOIN LATERAL jsonb_array_elements(COALESCE(d.attributes->'management_audit','[]'::jsonb)) audit WHERE d.dataset_id=%s",
        ]
        provenance_params = 6
        queries = {
            "scenes": "SELECT * FROM scenes WHERE dataset_id=%s ORDER BY acquisition_time DESC NULLS LAST,scene_id",
            "assets": "SELECT sa.* FROM scene_assets sa JOIN scenes s ON s.scene_id=sa.scene_id WHERE s.dataset_id=%s ORDER BY sa.created_at DESC,sa.scene_id,sa.asset_id",
            "bands": "SELECT sb.* FROM scene_bands sb JOIN scenes s ON s.scene_id=sb.scene_id WHERE s.dataset_id=%s ORDER BY sb.display_order,sb.scene_id,sb.asset_id,sb.band_code",
            "outputs": """
                SELECT * FROM (
                  SELECT o.output_version,'executor-' || md5(o.task_id) AS partition_run_id,NULL::text AS scene_id,NULL::text AS scene_key,o.status,
                         json_build_object('grid_type',o.grid_type,'grid_level',o.requested_grid_level,'partition_method',o.partition_method,'counts',o.counts::json)::jsonb AS details,
                         o.created_at,COALESCE(o.completed_at,o.failed_at) AS updated_at,'partition_output' AS source_kind
                    FROM partition_output_versions o JOIN datasets d ON d.dataset_id=o.dataset_id WHERE d.dataset_id=%s
                  UNION ALL SELECT prs.output_version,prs.partition_run_id,prs.scene_id,s.scene_key,prs.status,prs.grid_config,prs.created_at,prs.updated_at,'scene_partition'
                    FROM partition_run_scenes prs LEFT JOIN scenes s ON s.scene_id=prs.scene_id WHERE prs.dataset_id=%s
                ) output_rows
                ORDER BY created_at DESC, output_version, source_kind, partition_run_id, COALESCE(scene_id,'')
            """,
            "grid": """
                SELECT * FROM (
                  SELECT g.output_id,g.output_version,g.grid_type,g.grid_level,g.grid_level_name,g.space_code,g.bbox,g.geometry,g.created_at,'partition_grid_cell' AS source_kind
                    FROM partition_grid_cells g
                    JOIN partition_output_versions ov
                      ON ov.dataset_id=g.dataset_id AND ov.output_version=g.output_version
                     AND ov.status='completed'
                    JOIN datasets d ON d.dataset_id=g.dataset_id WHERE d.dataset_id=%s
                  UNION ALL SELECT 'partition-config:' || prs.partition_run_id || ':' || prs.scene_id,prs.output_version,
                         prs.grid_config->>'grid_type',NULLIF(prs.grid_config->>'requested_grid_level','')::int,
                         prs.grid_config->>'requested_grid_level_name',NULL::text,NULL::jsonb,NULL::jsonb,prs.created_at,'scene_grid_config'
                    FROM partition_run_scenes prs WHERE prs.dataset_id=%s
                ) grid_rows
                ORDER BY created_at DESC, output_id, source_kind, output_version
            """,
            "tiles": """
                SELECT t.output_id,t.output_version,t.source_asset_id,t.band_code,t.grid_type,t.grid_level,
                       t.time_bucket,t.space_code,t.tile_uri,t.tile_kind,t.publication_status,t.status,t.created_at,
                       b.band_name,b.unit AS band_unit,b.band_type,
                       st.st_code,qr.quality_run_id,qr.status AS quality_status,
                       'partition_tile' AS source_kind,NULL::jsonb AS provenance
                  FROM partition_tiles t
                  JOIN partition_output_versions ov
                    ON ov.dataset_id=t.dataset_id AND ov.output_version=t.output_version
                   AND ov.status='completed'
                  LEFT JOIN partition_datasets pd ON pd.dataset_id=t.dataset_id
                  LEFT JOIN LATERAL (
                    SELECT i.st_code
                      FROM partition_indexes i
                     WHERE i.dataset_id=t.dataset_id AND i.output_version=t.output_version
                       AND i.source_asset_id=t.source_asset_id AND i.band_code=t.band_code
                       AND i.grid_type=t.grid_type AND i.grid_level=t.grid_level
                       AND i.space_code=t.space_code AND i.time_bucket=t.time_bucket
                     ORDER BY (i.tile_output_id=t.output_id) DESC, i.created_at DESC, i.output_id
                     LIMIT 1
                  ) st ON TRUE
                  LEFT JOIN LATERAL (
                    SELECT q.quality_run_id,q.status
                      FROM partition_quality_runs q
                     WHERE q.dataset_id=t.dataset_id AND q.output_version=t.output_version
                     ORDER BY CASE WHEN q.quality_run_id=pd.current_quality_run_id THEN 1 ELSE 0 END DESC,
                              q.quality_sequence DESC,q.created_at DESC,q.quality_run_id DESC
                     LIMIT 1
                  ) qr ON TRUE
                  LEFT JOIN partition_dataset_bands b ON b.dataset_id=t.dataset_id
                    AND b.source_asset_id=t.source_asset_id AND b.band_code=t.band_code
                  JOIN datasets d ON d.dataset_id=t.dataset_id WHERE d.dataset_id=%s
                ORDER BY t.created_at DESC, t.output_id DESC
            """,
            "indexes": """
                SELECT i.output_id,i.output_version,i.space_code,i.value_ref_uri,i.st_code,i.created_at,'partition_index' AS source_kind,NULL::jsonb AS provenance
                  FROM partition_indexes i
                  JOIN partition_output_versions ov
                    ON ov.dataset_id=i.dataset_id AND ov.output_version=i.output_version
                   AND ov.status='completed'
                  JOIN datasets d ON d.dataset_id=i.dataset_id WHERE d.dataset_id=%s
                ORDER BY i.created_at DESC, i.output_id DESC
            """,
            "ingest-records": """
                SELECT irs.*,irs.provenance->>'quality_run_id' AS quality_run_id,ir.dataset_id,ir.status AS run_status,ir.requested_by,
                       s.scene_key,
                       COALESCE((
                         SELECT json_agg(json_build_object(
                           'band_unit_id',sb.band_unit_id,'band_code',sb.band_code,
                           'band_name',sb.band_name,'band_type',sb.band_type,'unit',sb.unit
                         ) ORDER BY sb.display_order,sb.band_code)
                         FROM scene_bands sb
                         WHERE sb.scene_id=irs.scene_id
                           AND sb.band_unit_id IN (SELECT jsonb_array_elements_text(irs.band_unit_ids))
                       ), '[]'::json) AS bands
                  FROM ingest_run_scenes irs
                  JOIN ingest_runs ir ON ir.ingest_run_id=irs.ingest_run_id
                  LEFT JOIN scenes s ON s.scene_id=irs.scene_id
                 WHERE ir.dataset_id=%s
                 ORDER BY irs.updated_at DESC,irs.ingest_run_id DESC,irs.scene_id DESC
            """,
            "quality": "SELECT q.* FROM partition_quality_runs q JOIN datasets d ON d.dataset_id=q.dataset_id WHERE d.dataset_id=%s ORDER BY q.created_at DESC,q.quality_sequence DESC,q.quality_run_id DESC",
            "publications": """
                SELECT p.*,
                       COALESCE((SELECT json_agg(json_build_object(
                         'source_asset_id', t.source_asset_id, 'band_code', t.band_code
                       ) ORDER BY t.source_asset_id, t.band_code)
                       FROM partition_publication_targets t WHERE t.publication_id=p.publication_id), '[]'::json) AS targets
                  FROM partition_publications p JOIN datasets d ON d.dataset_id=p.dataset_id
                 WHERE d.dataset_id=%s ORDER BY p.requested_at DESC,p.publication_id DESC
            """,
            "provenance": "SELECT * FROM (" + " UNION ALL ".join(provenance) + ") provenance_rows ORDER BY created_at DESC, relation_type, relation_id, COALESCE(scene_id,''), COALESCE(status,''), attributes::text",
        }
        if detail not in queries:
            raise ValueError(f"unknown dataset detail: {detail}")
        params = (dataset_id,) * (provenance_params if detail == "provenance" else (2 if detail in {"outputs", "grid"} else 1))
        return queries[detail], params

    @contextmanager
    def _connection(self) -> Iterator[Any]:
        if self.connection_factory is not None:
            connection = self.connection_factory()
            if hasattr(connection, "__enter__"):
                with connection as borrowed:
                    yield borrowed
                return
            try:
                yield connection
            finally:
                close = getattr(connection, "close", None)
                if close is not None:
                    close()
            return
        if not self.dsn:
            raise RuntimeError("OpenGauss DSN is required")
        with _PostgresPool.for_dsn(self.dsn).connection() as connection:
            yield connection

    @staticmethod
    def _normalize(value: Any) -> Any:
        if isinstance(value, dict):
            return {key: OpenGaussDatasetManagementRepository._normalize(item) for key, item in value.items()}
        if isinstance(value, tuple):
            return [OpenGaussDatasetManagementRepository._normalize(item) for item in value]
        return value


#: Datasets whose deletion job has not finished yet stay out of the list.
ACTIVE_DELETION_FILTER = (
    "NOT EXISTS (SELECT 1 FROM dataset_deletion_runs deletion "
    "WHERE deletion.dataset_id = d.dataset_id AND deletion.status IN ('queued','running'))"
)


DELETION_RECORD_COLUMNS = (
    "deletion_id", "dataset_id", "dataset_title", "status", "requested_by",
    "requested_at", "started_at", "finished_at", "available_at", "claimed_by",
    "claimed_at", "attempt_count", "progress", "result", "error_message", "updated_at",
)
DELETION_COLUMN_LIST = ", ".join(DELETION_RECORD_COLUMNS)


def translate_deletion_rejection(rejection: "DatasetDeletionRejected") -> Exception:
    """Map a plan rejection onto the exception the router already handles."""
    if rejection.code == "not_found":
        return ManagedDatasetNotFound(str(rejection))
    return DatasetManagementConflict(str(rejection))


def deletion_record(row: Any) -> dict[str, Any]:
    """Expose one deletion job row as JSON-safe fields (plan stays internal)."""
    record: dict[str, Any] = {}
    for key, value in dict(row).items():
        if isinstance(value, datetime):
            record[key] = value.astimezone(UTC).isoformat()
        else:
            record[key] = value
    return record


def deletion_result(
    plan: DeletionPlan,
    outcome: dict[str, Any],
    *,
    object_uris: list[str],
    actor: str,
) -> dict[str, Any]:
    """Rebuild the historical delete response from the batched step outcome."""
    steps = list(outcome.get("steps") or [])
    ingest_rows = {
        step["name"].split(".", 1)[1]: int(step["deleted"])
        for step in steps
        if step.get("group") == "ingest"
    }
    by_name = {step["name"]: int(step["deleted"]) for step in steps}
    return {
        "dataset_id": plan.dataset_id,
        "deleted": True,
        "deleted_scenes": len(plan.ids("scene_ids")),
        "deleted_partition_records": sum(
            int(step["deleted"]) for step in steps if step.get("group") == "partition"
        ),
        "deleted_load_batches": by_name.get("load.load_batches", 0),
        "deleted_scheduler_batches": by_name.get("scheduler.partition_batches", 0),
        "deleted_ingest_rows": sum(ingest_rows.values()),
        "deleted_ingest_rows_by_table": ingest_rows,
        "object_uris": sorted(object_uris),
        "deleted_by": actor,
        "steps": steps,
        "elapsed_seconds": outcome.get("elapsed_seconds"),
        "batch_size": outcome.get("batch_size"),
    }


def _now_text() -> str:
    return datetime.now(UTC).isoformat()


def _parse_timestamp(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise DatasetMetadataConflict("invalid expected_updated_at timestamp") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _format_timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def _next_timestamp(current: datetime | None) -> datetime:
    now = datetime.now(UTC)
    if current is not None and now <= current:
        return current + timedelta(microseconds=1)
    return now


def _require_current_metadata(current: datetime | None, expected: datetime | str | None) -> None:
    if expected is None:
        return
    if _parse_timestamp(expected) != current:
        raise DatasetMetadataConflict("数据集元数据已被其他页面修改，请载入最新内容后再保存")


def _owned_partition_object(value: Any, dataset_id: str) -> bool:
    """Only generated partition outputs below this dataset's version prefix qualify.

    Loader/user source objects are refused outright (defence in depth: the version
    prefix never contains source data, but a bad row must not be able to reach it).
    """
    if not value:
        return False
    parsed = urlparse(unquote(str(value)))
    if (
        parsed.scheme.lower() != "s3"
        or not parsed.netloc
        or parsed.query
        or parsed.fragment
        or not parsed.path.startswith(f"/partition/{dataset_id}/versions/")
    ):
        return False
    lowered = parsed.path.lower()
    if parsed.netloc.lower().startswith(SOURCE_BUCKET_PREFIXES):
        return False
    return not any(marker in lowered for marker in SOURCE_PATH_MARKERS)
