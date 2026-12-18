"""Typed coordinator consumption of a previously identity-verified result."""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import fields
from typing import Any

from cube_split.ingest.managed_output_ingest import ManagedRasterRows
from cube_split.ingest.ray_ingest_job import CubeFactRecord, RawAssetRecord

from cube_web.services.postprocess_mailbox import MailboxError, PostprocessManifest
from cube_web.services.quality_rules import QualityFinding


def _records(result: Any, cls: type) -> list:
    names = {field.name for field in fields(cls)}
    if not isinstance(result, list) or any(not isinstance(row, dict) or set(row) != names for row in result):
        raise MailboxError("mailbox result contains malformed typed rows")
    return [cls(**row) for row in result]


def decode_postprocess_result(
    manifest: PostprocessManifest, result: dict[str, Any],
) -> list[QualityFinding] | ManagedRasterRows:
    work = manifest.work
    if manifest.kind == "quality":
        if (
            set(result) != {"run_id", "dataset_id", "ordinal", "rule_version", "findings"}
            or any(result.get(key) != work.get(key) for key in ("run_id", "dataset_id", "ordinal", "rule_version"))
        ):
            raise MailboxError("mailbox findings do not belong to the exact assigned rule shard")
        findings = _records(result["findings"], QualityFinding)
        assets = {row["source_asset_id"] for row in work["rows"]}
        codes = {"invalid_carbon_source", "invalid_cog_uri", "invalid_checksum",
                 "object_reader_unavailable", "source_object_unreadable"}
        if not all(
            isinstance(finding.source_asset_id, str) and finding.source_asset_id in assets
            and isinstance(finding.error_code, str) and finding.error_code in codes
            and isinstance(finding.message, str)
            for finding in findings
        ):
            raise MailboxError("mailbox findings include an asset outside the assigned shard")
        return findings

    if (
        set(result) != {"dataset_id", "output_dataset_id", "job_id", "rows"}
        or any(result.get(key) != work.get(key) for key in ("dataset_id", "output_dataset_id", "job_id"))
    ):
        raise MailboxError("mailbox raster payload belongs to a different ingest")
    rows = result["rows"]
    if (
        not isinstance(rows, dict) or set(rows) != {"dataset_id", "sensor", "raw", "cube", "entity_tiles"}
        or rows["dataset_id"] != work["dataset_id"] or not isinstance(rows["sensor"], str)
    ):
        raise MailboxError("mailbox raster rows do not match the ingest target")
    raw = _records(rows["raw"], RawAssetRecord)
    cube = _records(rows["cube"], CubeFactRecord)
    _verify_raster_scope(work, manifest.output_version, raw, cube, rows["entity_tiles"])
    return ManagedRasterRows(rows["dataset_id"], rows["sensor"], raw, cube, rows["entity_tiles"])


def _verify_raster_scope(work: dict, version: str, raw: list, cube: list, tiles: Any) -> None:
    snapshot = work["snapshot"]
    known_scenes = {str(scene["asset_id"]): scene for scene in snapshot["scene_assets"]}
    expected_raw: dict[tuple[str, str], tuple[str, str]] = {}
    expected_cube: dict[tuple[str, int, str, str, str], tuple[str, str, str, str]] = {}
    expected_scenes: dict[tuple[str, int, str, str, str], set[str]] = {}
    expected_tiles: Counter = Counter()
    for row in snapshot["indexes"]:
        scene = known_scenes[str(row["source_asset_id"])]
        scene_id = str(scene["scene_id"])
        band = str(row["band_code"])
        acquisition = str(row.get("acquisition_time") or scene.get("acquisition_time") or row.get("time_start"))
        source_uri = str(row.get("cog_uri") or row.get("source_uri") or "")
        value_uri = str(row["value_ref_uri"])
        st_code = str(row["st_code"])
        key = (str(row["grid_type"]), int(row["grid_level"]), str(row["space_code"]), str(row["time_bucket"]), band)
        expected_raw.setdefault((scene_id, band), (source_uri, acquisition))
        expected_scenes.setdefault(key, set()).add(scene_id)
        winner = (acquisition, scene_id, st_code, value_uri)
        if key not in expected_cube or winner[:2] > expected_cube[key][:2]:
            expected_cube[key] = winner
        if work["entity"]:
            expected_tiles[(scene_id, acquisition, *key, st_code, source_uri, value_uri)] += 1

    actual_raw = {(r.scene_id, r.band): (r.raw_cog_uri, r.acq_time) for r in raw}
    if (
        len(actual_raw) != len(raw) or actual_raw != expected_raw
        or any(r.dataset != work["dataset_id"] or r.version != version or r.run_id != work["job_id"] for r in raw)
    ):
        raise MailboxError("mailbox raster rows exceed the assigned job/version/input scope")

    seen = set()
    try:
        for fact in cube:
            key = (fact.grid_type, fact.grid_level, fact.space_code, fact.time_bucket, fact.band)
            expected = expected_cube.get(key)
            if (
                key in seen or expected is None or (fact.st_code, fact.value_ref_uri) != expected[2:]
                or fact.cube_version != version or fact.run_id != work["job_id"]
                or fact.source_scene_count != len(expected_scenes[key]) or fact.quality_rule != "quality_approved_output"
                or json.loads(fact.provenance_json) != {
                    "winner_scene_id": expected[1], "candidate_scene_ids": sorted(expected_scenes[key]),
                    "rule": "quality_approved_output",
                }
            ):
                raise MailboxError("mailbox cube facts do not match the exact grid key and selected candidate")
            seen.add(key)
        if seen != set(expected_cube):
            raise MailboxError("mailbox cube facts are missing requested keys")
        if not isinstance(tiles, list):
            raise MailboxError("mailbox entity tiles must be an object array")
        actual_tiles = Counter(
            (row["scene_id"], row["acq_time"], row["grid_type"], row["grid_level"], row["space_code"], row["time_bucket"],
             row["band"], row["st_code"], row["source_asset_path"], row["entity_tile_uri"])
            for row in tiles
        )
        if actual_tiles != expected_tiles or any(row.get("asset_path") != row.get("entity_tile_uri") for row in tiles):
            raise MailboxError("mailbox entity tiles do not match the exact scene, grid, band and asset scope")
    except (KeyError, TypeError, ValueError):
        raise MailboxError("mailbox contains malformed or out-of-scope raster keys") from None
