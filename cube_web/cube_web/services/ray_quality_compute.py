"""Restricted quality compute path: workers return findings, never persist them."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import urlsplit

from cube_split.jobs.ray_read_only import ReadOnlyTransferNotEligible, run_read_only_shards

from cube_web.services.quality_object_reader import quality_object_reader
from cube_web.services.quality_rules import QualityFinding, default_rule_registry, evaluate_asset_readability_rows

_ALLOWED_SOURCE_FIELDS = frozenset({"source_asset_id", "cog_uri", "source_uri", "source_format", "checksum"})
_MAX_SHARDS = 256
_MAX_TRANSFER_BYTES = 16 * 1024 * 1024
_MAX_SHARD_BYTES = 256 * 1024


@dataclass(frozen=True)
class ReadabilityShard:
    run_id: str
    dataset_id: str
    output_version: str
    rule_version: str
    ordinal: int
    data_type: str
    rows: tuple[dict[str, Any], ...]

    @property
    def identity(self) -> tuple[str, str, str, str, int]:
        return self.run_id, self.dataset_id, self.output_version, self.rule_version, self.ordinal


def _readability_on_worker(
    payload: ReadabilityShard, *, object_reader: Any = None,
) -> tuple[tuple[str, str, str, str, int], list[QualityFinding]]:
    rule = default_rule_registry().get("asset_readability")
    if (rule is None or rule.implementation_version != payload.rule_version
            or not rule.applies(data_type=payload.data_type, product_type=None)):
        raise RuntimeError("quality worker does not implement the requested rule snapshot")
    findings = evaluate_asset_readability_rows(
        payload.rows, data_type=payload.data_type,
        object_reader=object_reader if object_reader is not None else quality_object_reader(),
    )
    return payload.identity, list(findings)


def _portable_asset_rows(scoped_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    result = []
    for source in scoped_rows:
        row = {key: val for key, val in source.items() if key in _ALLOWED_SOURCE_FIELDS}
        if (not isinstance(row.get("source_asset_id"), str)
                or any(value is not None and not isinstance(value, str) for value in row.values())):
            raise ReadOnlyTransferNotEligible("asset fields not eligible for remote transfer; keep the original local quality rule")
        for field in ("cog_uri", "source_uri"):
            value = row.get(field)
            if not value:
                continue
            try:
                uri = urlsplit(value.strip())
                eligible = (uri.scheme == "s3" and bool(uri.netloc) and not (
                    uri.username or uri.password or uri.query or uri.fragment or "@" in uri.netloc
                ))
            except ValueError:
                eligible = False
            if not eligible:
                raise ReadOnlyTransferNotEligible("source URI not eligible for remote transfer; keep the original local quality rule")
        result.append(row)
    return result


def _estimated_bytes(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def evaluate_readability_on_ray(
    ray: Any,
    *,
    run_id: str,
    dataset_id: str,
    output_version: str,
    rule_version: str,
    data_type: str,
    scoped_rows: list[dict[str, Any]],
    worker_resource: str,
    granted_slots: int,
    lease_alive: Callable[[], bool],
    timeout_seconds: float,
    shard_rows: int = 32,
) -> list[QualityFinding]:
    """Evaluate the same readability rule on immutable version-scoped assets.

    A controller determines scope before calling. No database transaction,
    credentials, or publication authority are included in the task arguments.
    """
    if not all(isinstance(key, str) and key.strip() for key in (run_id, dataset_id, output_version, rule_version)):
        raise ValueError("quality run, dataset, output version and rule version are required")
    if type(shard_rows) is not int or not 1 <= shard_rows <= 64 or len(scoped_rows) > _MAX_SHARDS * shard_rows:
        raise ReadOnlyTransferNotEligible("quality snapshot exceeds the bounded asset fan-out")
    if any(row.get("dataset_id") != dataset_id or row.get("output_version") != output_version for row in scoped_rows):
        raise ValueError("quality asset rows are outside the selected dataset/version")
    rows = _portable_asset_rows(scoped_rows)
    if _estimated_bytes(rows) > _MAX_TRANSFER_BYTES:
        raise ReadOnlyTransferNotEligible("quality asset snapshot exceeds the transfer envelope")
    payloads = [
        ReadabilityShard(run_id, dataset_id, output_version, rule_version, i // shard_rows, data_type,
                         tuple(rows[i:i + shard_rows]))
        for i in range(0, len(rows), shard_rows)
    ]
    if any(_estimated_bytes({"identity": payload.identity, "rows": payload.rows}) > _MAX_SHARD_BYTES for payload in payloads):
        raise ReadOnlyTransferNotEligible("quality shard exceeds the transfer envelope")
    raw = run_read_only_shards(
        ray, _readability_on_worker, payloads, worker_resource=worker_resource,
        granted_slots=granted_slots, lease_alive=lease_alive, timeout_seconds=timeout_seconds,
    )
    findings: list[QualityFinding] = []
    for payload, (identity, result) in zip(payloads, raw, strict=True):
        if identity != payload.identity:
            raise RuntimeError("quality worker returned a different run, rule, version or shard")
        sources = {row.get("source_asset_id") for row in payload.rows}
        if any(not isinstance(item, QualityFinding) or item.source_asset_id not in sources for item in result):
            raise RuntimeError("quality worker returned findings outside its asset scope")
        findings.extend(result)
    return findings

def bind_readability_executor(
    ray: Any, *, worker_resource: str, granted_slots: int, timeout_seconds: float,
) -> Callable:
    """Adapt a managed grant to the coordinator's injectable readability hook."""
    def execute(request, lease_alive):
        return evaluate_readability_on_ray(
            ray, run_id=str(request.quality_run_id), dataset_id=request.dataset_id,
            output_version=request.output_version, rule_version=request.rule_version,
            data_type=request.data_type, scoped_rows=list(request.rows), worker_resource=worker_resource,
            granted_slots=granted_slots, lease_alive=lease_alive, timeout_seconds=timeout_seconds,
        )
    return execute
