"""Store-side carbon-direct publication, manifest validation and detail gating."""

from __future__ import annotations

import gzip
import json
from hashlib import sha256
from types import SimpleNamespace

import pytest

from cube_web.services.partition_chunk_validation import LogicalChunkValidationError
from cube_web.services.partition_carbon_validation import (
    validate_carbon_direct_output,
    validate_carbon_direct_result,
)
from cube_web.services.partition_domain_store import (
    InMemoryPartitionDomainStore,
    OpenGaussPartitionDomainStore,
)


def _request() -> SimpleNamespace:
    asset = SimpleNamespace(
        source_asset_id="asset-a",
        cog_uri=None,
        source_uri="s3://cube/source/a.nc4",
        source_kind="raw",
        source_format="netcdf",
        checksum="a" * 64,
        bbox=None,
        crs=None,
        time_start="2026-07-01T00:00:00Z",
        time_end="2026-07-01T01:00:00Z",
        attributes={},
    )
    band = SimpleNamespace(
        source_asset_id="asset-a",
        band_code="B04",
        band_name="red",
        band_type="spectral",
        unit=None,
        display_order=0,
        attributes={},
    )
    dataset = SimpleNamespace(
        dataset_id="dataset-a",
        dataset_code="dataset-a",
        dataset_title="Dataset A",
        data_type="carbon",
        product_type="xco2",
        assets=(asset,),
        bands=(band,),
        attributes={},
    )
    return SimpleNamespace(
        batch_id="batch-a",
        grid_type="isea4h",
        requested_grid_level=6,
        partition_method="entity",
        cover_mode="intersect",
        datasets=(dataset,),
    )


def _cell_row(index: int = 0) -> dict[str, object]:
    return {
        "output_id": f"cell-{index}",
        "grid_type": "isea4h",
        "grid_level": 6,
        "space_code": f"cell-space-{index}",
        "topology_code": None,
        "bbox": [100.0, 20.0, 101.0, 21.0],
        "geometry": {"type": "Polygon", "coordinates": []},
        "tile_count": 1,
        "index_count": 1,
    }


def _descriptor(
    chunk_id: str = "a" * 32,
    *,
    version: str = "version-a",
    tile_count: int = 1,
    index_count: int = 1,
    grid_cell_count: int = 0,
    inserted_counts: dict[str, object] | None = None,
    carbon_direct: object = True,
) -> dict[str, object]:
    descriptor: dict[str, object] = {
        "chunk_id": chunk_id,
        "object_uri": f"s3://cube/partition/dataset-a/versions/{version}/logical-chunks/{chunk_id}.jsonl.gz",
        "checksum": "a" * 64,
        "byte_size": 100,
        "grid_cell_count": grid_cell_count,
        "tile_count": tile_count,
        "index_count": index_count,
        "inserted_counts": (
            {"grid_cells": 0, "tiles": tile_count, "indexes": index_count}
            if inserted_counts is None
            else inserted_counts
        ),
        "manifest_checksum": "c" * 64,
    }
    if carbon_direct is not None:
        descriptor["carbon_direct"] = carbon_direct
    return descriptor


def _result(
    version: str = "version-a",
    *,
    chunks: tuple[dict[str, object], ...] = (),
    planned: tuple[str, ...] | None = None,
    grid_cells: tuple[dict[str, object], ...] = (),
    tiles: tuple[dict[str, object], ...] = (),
    indexes: tuple[dict[str, object], ...] = (),
) -> SimpleNamespace:
    return SimpleNamespace(
        dataset_id="dataset-a",
        task_id="task-a",
        output_version=version,
        grid_type="isea4h",
        requested_grid_level=6,
        partition_method="entity",
        object_prefix=f"partition/dataset-a/versions/{version}/",
        tiles=tiles,
        indexes=indexes,
        grid_cells=grid_cells,
        chunks=chunks,
        planned_chunk_ids=planned,
    )


def _manifest_record(
    kind: str,
    output_id: str,
    *,
    asset: str = "asset-a",
    band: str = "B04",
    grid_type: str = "isea4h",
    grid_level: int = 6,
    space_code: str = "cell-space-0",
    topology: str | None = None,
    time_bucket: str = "20260701-000000000",
    tile_output_id: str | None = None,
    digest: str = "b" * 64,
) -> dict[str, object]:
    return {
        "kind": kind,
        "output_id": output_id,
        "source_asset_id": asset,
        "band_code": band,
        "grid_type": grid_type,
        "grid_level": grid_level,
        "space_code": space_code,
        "topology_code": topology,
        "time_bucket": time_bucket,
        "tile_output_id": tile_output_id if kind == "indexes" else None,
        "row_sha256": digest,
    }


def _manifest_artifacts(
    descriptor: dict[str, object],
    records: list[dict[str, object]],
    *,
    dataset_id: str = "dataset-a",
    version: str = "version-a",
) -> tuple[dict[str, SimpleNamespace], dict[str, bytes], dict[str, bytes]]:
    chunk_id = str(descriptor["chunk_id"])
    chunk_body = gzip.compress(b"chunk-body")
    descriptor["checksum"] = sha256(chunk_body).hexdigest()
    descriptor["byte_size"] = len(chunk_body)
    ordered = sorted(records, key=lambda item: (str(item["kind"]), str(item["output_id"])))
    content = b"".join(
        json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode() + b"\n"
        for record in ordered
    )
    manifest_body = gzip.compress(content)
    manifest_checksum = sha256(manifest_body).hexdigest()
    descriptor["manifest_checksum"] = manifest_checksum
    rows_sha256 = sha256(
        "".join(
            f"{record['kind']}:{record['output_id']}:{record['row_sha256']}\n"
            for record in ordered
        ).encode("utf-8")
    ).hexdigest()
    chunk_manifest = {
        "schema_version": 1,
        "carbon_direct": True,
        "chunk_id": chunk_id,
        "dataset_id": dataset_id,
        "output_version": version,
        "source_asset_id": "asset-a",
        "band_code": "B04",
        "slice": [0, 1],
        "checksum": descriptor["checksum"],
        "byte_size": len(chunk_body),
        "grid_cell_count": 0,
        "tile_count": int(descriptor["tile_count"]),
        "index_count": int(descriptor["index_count"]),
        "rows_sha256": rows_sha256,
    }
    receipt = {
        "schema_version": 1,
        "kind": "carbon-rows-manifest",
        "carbon_direct": True,
        "chunk_id": chunk_id,
        "dataset_id": dataset_id,
        "output_version": version,
        "source_asset_id": "asset-a",
        "band_code": "B04",
        "checksum": manifest_checksum,
        "byte_size": len(manifest_body),
        "row_count": len(ordered),
        "tile_count": int(descriptor["tile_count"]),
        "index_count": int(descriptor["index_count"]),
        "rows_sha256": rows_sha256,
    }
    chunk_key = f"partition/{dataset_id}/versions/{version}/logical-chunks/{chunk_id}.jsonl.gz"
    manifest_key = f"partition/{dataset_id}/versions/{version}/logical-chunks/{chunk_id}.manifest.jsonl.gz"
    stats = {
        chunk_key: SimpleNamespace(
            size=len(chunk_body),
            metadata={
                "checksum-sha256": descriptor["checksum"],
                "carbon-chunk-manifest": json.dumps(chunk_manifest),
            },
        ),
        manifest_key: SimpleNamespace(
            size=len(manifest_body),
            metadata={
                "checksum-sha256": manifest_checksum,
                "carbon-rows-manifest": json.dumps(receipt),
            },
        ),
    }
    return stats, {chunk_key: chunk_body, manifest_key: manifest_body}, {"chunk_key": chunk_key, "chunk_body": chunk_body}


class _Response:
    def __init__(self, data: bytes) -> None:
        self._data = data
        self._offset = 0
        self.closed = False

    def read(self, size: int = -1) -> bytes:
        if size < 0:
            size = len(self._data) - self._offset
        block = self._data[self._offset : self._offset + size]
        self._offset += len(block)
        return block

    def close(self) -> None:
        self.closed = True

    def release_conn(self) -> None:
        return None


class _FakeCarbonClient:
    def __init__(self, stats: dict[str, SimpleNamespace], objects: dict[str, bytes]) -> None:
        self.stats = stats
        self.objects = objects
        self.get_keys: list[str] = []

    def stat_object(self, _bucket: str, key: str) -> SimpleNamespace:
        if key not in self.stats:
            raise RuntimeError(f"missing stat: {key}")
        return self.stats[key]

    def get_object(self, _bucket: str, key: str) -> _Response:
        self.get_keys.append(key)
        if key not in self.objects:
            raise RuntimeError(f"missing object: {key}")
        return _Response(self.objects[key])


class _RecordingConnection:
    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple[object, ...]]] = []

    def __enter__(self) -> "_RecordingConnection":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def commit(self) -> None:
        self.statements.append(("COMMIT", ()))


def test_carbon_direct_descriptors_reject_unsafe_shapes() -> None:
    store = OpenGaussPartitionDomainStore(connection_factory=lambda: object())
    descriptor = _descriptor()
    cell = _cell_row()
    valid = _result(chunks=(descriptor,), planned=(str(descriptor["chunk_id"]),), grid_cells=(cell,))
    assert validate_carbon_direct_result(valid, valid.planned_chunk_ids, list(valid.chunks)) is True

    missing_plan = _result(chunks=(descriptor,), planned=None, grid_cells=(cell,))
    with pytest.raises(LogicalChunkValidationError, match="requires planned_chunk_ids"):
        store.record_output_chunks(missing_plan)

    mixed = _result(
        chunks=(descriptor, _descriptor("b" * 32, carbon_direct=False)),
        planned=(str(descriptor["chunk_id"]), "b" * 32),
        grid_cells=(cell,),
    )
    with pytest.raises(LogicalChunkValidationError, match="mixes carbon_direct"):
        store.record_output_chunks(mixed)

    bad_cell_count = _result(
        chunks=(_descriptor(grid_cell_count=1),),
        planned=(str(descriptor["chunk_id"]),),
        grid_cells=(cell,),
    )
    with pytest.raises(LogicalChunkValidationError, match="grid_cell_count=0"):
        store.record_output_chunks(bad_cell_count)

    partial_counts = _result(
        chunks=(_descriptor(inserted_counts={"tiles": 1, "indexes": 1}),),
        planned=(str(descriptor["chunk_id"]),),
        grid_cells=(cell,),
    )
    with pytest.raises(LogicalChunkValidationError, match="inserted_counts"):
        store.record_output_chunks(partial_counts)

    inline_tiles = _result(
        chunks=(descriptor,),
        planned=(str(descriptor["chunk_id"]),),
        grid_cells=(cell,),
        tiles=({"output_id": "tile-a"},),
    )
    with pytest.raises(LogicalChunkValidationError, match="inline tiles"):
        store.record_output_chunks(inline_tiles)

    duplicate_cells = _result(
        chunks=(descriptor,),
        planned=(str(descriptor["chunk_id"]),),
        grid_cells=(cell, dict(cell, output_id="cell-dup")),
    )
    with pytest.raises(LogicalChunkValidationError, match="duplicate carbon direct grid cell"):
        store.record_output_chunks(duplicate_cells)


def test_carbon_manifest_verification_recomputes_rows_sha256_and_never_reads_chunk_body() -> None:
    from cube_web.services.partition_carbon_validation import verify_carbon_manifest_object

    descriptor = _descriptor(tile_count=1, index_count=1)
    records = [
        _manifest_record("tiles", "tile-1", digest="1" * 64),
        _manifest_record("indexes", "index-1", digest="2" * 64),
    ]
    stats, objects, _ = _manifest_artifacts(descriptor, records)
    client = _FakeCarbonClient(stats, objects)
    assert verify_carbon_manifest_object(
        client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="version-a"
    ) == descriptor["chunk_id"]
    assert client.get_keys == [
        "partition/dataset-a/versions/version-a/logical-chunks/" + str(descriptor["chunk_id"]) + ".manifest.jsonl.gz"
    ]

    # Tamper a row digest in the body without updating metadata -> rows_sha256 mismatch.
    tampered = [dict(record) for record in records]
    tampered[0]["row_sha256"] = "f" * 64
    content = b"".join(
        json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode() + b"\n"
        for record in sorted(tampered, key=lambda item: (item["kind"], item["output_id"]))
    )
    body = gzip.compress(content)
    manifest_key = "partition/dataset-a/versions/version-a/logical-chunks/" + str(descriptor["chunk_id"]) + ".manifest.jsonl.gz"
    stats[manifest_key] = SimpleNamespace(
        size=len(body),
        metadata={
            "checksum-sha256": sha256(body).hexdigest(),
            "carbon-rows-manifest": stats[manifest_key].metadata["carbon-rows-manifest"],
        },
    )
    objects[manifest_key] = body
    with pytest.raises(LogicalChunkValidationError, match="rows_sha256|metadata|checksum"):
        verify_carbon_manifest_object(
            client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="version-a"
        )


def test_carbon_chunk_artifact_streams_bytes_and_binds_manifest_checksum() -> None:
    from cube_web.services.partition_carbon_validation import (
        verify_carbon_chunk_artifact,
        verify_carbon_chunk_body,
    )

    descriptor = _descriptor(tile_count=1, index_count=1)
    records = [
        _manifest_record("tiles", "tile-1", digest="1" * 64),
        _manifest_record("indexes", "index-1", digest="2" * 64),
    ]
    stats, objects, extra = _manifest_artifacts(descriptor, records)
    client = _FakeCarbonClient(stats, objects)
    assert verify_carbon_chunk_artifact(
        client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="version-a"
    ) == descriptor["chunk_id"]

    # Same-length corruption must be caught by streaming the actual compressed bytes.
    chunk_key = str(extra["chunk_key"])
    corrupted = bytearray(objects[chunk_key])
    corrupted[-1] ^= 0xFF
    objects[chunk_key] = bytes(corrupted)
    with pytest.raises(LogicalChunkValidationError, match="sha256|gzip|chunk"):
        verify_carbon_chunk_body(
            client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="version-a"
        )

    # Manifest checksum is bound to the worker descriptor, not only object metadata.
    objects[chunk_key] = extra["chunk_body"]
    descriptor["manifest_checksum"] = "d" * 64
    with pytest.raises(LogicalChunkValidationError, match="manifest checksum|checksum"):
        verify_carbon_chunk_artifact(
            client, descriptor, bucket="cube", dataset_id="dataset-a", output_version="version-a"
        )


def test_complete_output_writes_grid_cells_and_validates_before_commit(monkeypatch) -> None:
    connection = _RecordingConnection()
    store = OpenGaussPartitionDomainStore(connection_factory=lambda: connection)
    monkeypatch.setattr(store, "_assert_live_schema", lambda _connection: None)
    events: list[str] = []
    copied: dict[str, list[tuple[object, ...]]] = {}
    validation_flags: list[bool] = []

    def copy_insert(_connection, *, table, columns, rows, key_columns, dedupe_batch_size=None):
        rows_list = list(rows)
        copied[table] = rows_list
        events.append(f"copy:{table}")

    def execute(_connection, sql, params=()):
        events.append(f"exec:{sql}")
        return None

    def validate(_connection, result, *, carbon_grid_cells_persisted=False):
        validation_flags.append(carbon_grid_cells_persisted)
        events.append("validate")

    def fetchall(_connection, sql, _params=()):
        if "FROM partition_datasets" in sql:
            return [{"dataset_id": "dataset-a", "batch_id": "batch-a"}]
        if "FROM partition_job_attempts" in sql:
            return [{
                "task_id": "task-a",
                "batch_id": "batch-a",
                "payload": {"strict_partition_request": True, "datasets": [{"dataset_id": "dataset-a"}]},
            }]
        if "FROM partition_output_versions" in sql:
            return [{"task_id": "task-a", "status": "staging"}]
        if "AS grid_cells" in sql:
            return [{"tiles": 1, "indexes": 1, "grid_cells": 1}]
        return []

    monkeypatch.setattr(store, "_copy_insert_many", copy_insert)
    monkeypatch.setattr(store, "_execute", execute)
    monkeypatch.setattr(store, "_validate_planned_output", validate)
    monkeypatch.setattr(store, "_fetchall", fetchall)
    monkeypatch.setattr(store, "_merge_insert", lambda *_args, **_kwargs: None)
    result = _result(
        chunks=(_descriptor(),),
        planned=("a" * 32,),
        grid_cells=(_cell_row(),),
    )

    store.complete_output(result)

    assert copied["partition_tiles"] == []
    assert copied["partition_indexes"] == []
    assert len(copied["partition_grid_cells"]) == 1
    assert copied["partition_grid_cells"][0][0] == "cell-0"
    assert copied["partition_grid_cells"][0][1:3] == ("dataset-a", "version-a")
    assert validation_flags == [True]
    assert events.index("validate") < next(
        index for index, event in enumerate(events)
        if event.startswith("exec:") and "UPDATE partition_output_versions" in event
    )

    failure_store = OpenGaussPartitionDomainStore(connection_factory=lambda: connection)
    monkeypatch.setattr(failure_store, "_assert_live_schema", lambda _connection: None)
    monkeypatch.setattr(failure_store, "_copy_insert_many", copy_insert)
    monkeypatch.setattr(failure_store, "_execute", execute)
    monkeypatch.setattr(failure_store, "_fetchall", fetchall)
    monkeypatch.setattr(failure_store, "_merge_insert", lambda *_args, **_kwargs: None)

    def reject(_connection, result, *, carbon_grid_cells_persisted=False):
        raise LogicalChunkValidationError("injected carbon validation failure")

    monkeypatch.setattr(failure_store, "_validate_planned_output", reject)
    before = len(connection.statements)
    with pytest.raises(LogicalChunkValidationError, match="injected"):
        failure_store.complete_output(result)
    assert not any(
        "status = 'completed'" in sql for sql, _params in connection.statements[before:]
    ) or all("status = 'completed'" not in sql for sql, _params in connection.statements[before:])


def test_result_rows_and_promote_skip_direct_tiles_but_yield_carbon_grid_cells() -> None:
    store = OpenGaussPartitionDomainStore(connection_factory=lambda: object())
    descriptor = _descriptor()
    result = _result(chunks=(descriptor,), planned=("a" * 32,), grid_cells=(_cell_row(),))

    cells = list(store._result_rows(None, result, "grid_cells"))
    assert len(cells) == 1 and cells[0]["output_id"] == "cell-0"
    assert list(store._result_rows(None, result, "tiles")) == []
    assert list(store._result_rows(None, result, "indexes")) == []

    # promote must validate the carbon shape and then skip staging merge entirely.
    store.promote_logical_staging(result)


def test_validate_carbon_direct_output_uses_manifest_and_rejects_target_drift(monkeypatch) -> None:
    import sys

    from cube_split import runtime_config

    descriptor = _descriptor(tile_count=1, index_count=1)
    records = [
        _manifest_record("tiles", "tile-1", digest="1" * 64),
        _manifest_record("indexes", "index-1", digest="2" * 64),
    ]
    stats, objects, _ = _manifest_artifacts(descriptor, records)
    client = _FakeCarbonClient(stats, objects)
    monkeypatch.setattr(
        runtime_config,
        "minio_settings",
        lambda: SimpleNamespace(
            endpoint="minio:9000", access_key="a", secret_key="b", bucket="cube", secure=False
        ),
    )
    monkeypatch.setitem(sys.modules, "minio", SimpleNamespace(Minio=lambda *args, **kwargs: client))

    store = OpenGaussPartitionDomainStore()
    copied: dict[str, list[tuple[object, ...]]] = {}
    monkeypatch.setattr(store, "_execute", lambda *_args, **_kwargs: None)

    def copy_rows(_connection, table, _columns, rows):
        if "tmp_carbon_manifest_" in table:
            copied.setdefault("manifest", []).extend(rows)
        elif "tmp_carbon_cells_" in table:
            copied.setdefault("cells", []).extend(rows)

    monkeypatch.setattr(store, "_copy_validation_rows", copy_rows)
    scenario = {"offender": None}

    def fetchall(_connection, sql, _params=()):
        if "FROM partition_output_chunks" in sql:
            return [{
                "chunk_id": descriptor["chunk_id"],
                "object_uri": descriptor["object_uri"],
                "checksum": descriptor["checksum"],
                "byte_size": descriptor["byte_size"],
                "grid_cell_count": 0,
                "tile_count": 1,
                "index_count": 1,
                "status": "verified",
            }]
        if "FROM partition_dataset_assets" in sql:
            return [{"source_asset_id": "asset-a"}]
        if "FROM partition_dataset_bands" in sql:
            return [{"source_asset_id": "asset-a", "band_code": "B04"}]
        offender = scenario["offender"]
        if offender == "extra-tile" and "EXCEPT SELECT output_id FROM tmp_carbon_manifest_" in sql:
            return [{"output_id": "tile-extra"}]
        if offender == "missing-tile" and "SELECT output_id FROM tmp_carbon_manifest_" in sql and "EXCEPT" in sql:
            return [{"output_id": "tile-missing"}]
        if offender == "duplicate-index" and "GROUP BY kind, output_id" in sql:
            return [{"kind": "indexes", "output_id": "index-1"}]
        if offender == "orphan-index" and "i.tile_output_id IS NOT NULL" in sql:
            return [{"output_id": "index-orphan"}]
        if offender == "cell-count" and "cell.tile_count" in sql and "actual.tile_count" in sql:
            return [{"output_id": "cell-0"}]
        return []

    monkeypatch.setattr(store, "_fetchall", fetchall)
    result = _result(chunks=(descriptor,), planned=(str(descriptor["chunk_id"]),), grid_cells=(_cell_row(),))

    def validate() -> None:
        validate_carbon_direct_output(
            store,
            object(),
            result,
            result.planned_chunk_ids,
            list(result.chunks),
            grid_cells_persisted=True,
        )

    validate()
    manifest_rows = copied["manifest"]
    assert [row[0] for row in manifest_rows] == ["indexes", "tiles"]
    assert [row[10] for row in manifest_rows] == ["2" * 64, "1" * 64]
    assert all(not key.endswith(".jsonl.gz") or key.endswith(".manifest.jsonl.gz") for key in client.get_keys)

    for offender, match in (
        ("extra-tile", "unexpected carbon direct"),
        ("missing-tile", "carbon direct tiles rows are missing"),
        ("duplicate-index", "duplicate carbon direct manifest"),
        ("orphan-index", "reference unknown tiles"),
        ("cell-count", "grid cell"),
    ):
        scenario["offender"] = offender
        with pytest.raises(LogicalChunkValidationError, match=match):
            validate()


def test_managed_dataset_detail_sql_hides_uncompleted_rows() -> None:
    from cube_web.services.dataset_management import OpenGaussDatasetManagementRepository

    for detail, expected_params in (("tiles", 1), ("indexes", 1), ("grid", 2)):
        sql, params = OpenGaussDatasetManagementRepository._detail_sql(detail, "dataset-a")
        assert "partition_output_versions" in sql
        assert "ov.status='completed'" in sql
        assert params == ("dataset-a",) * expected_params
    overview = OpenGaussDatasetManagementRepository._overview_sql("TRUE")
    for table in ("partition_tiles", "partition_indexes", "partition_grid_cells"):
        assert table not in overview


def test_detail_queries_only_expose_completed_outputs() -> None:
    store = OpenGaussPartitionDomainStore(connection_factory=lambda: _RecordingConnection())
    for noun in ("tiles", "indexes", "grid_cells"):
        sql, _params = store._detail_query(
            noun, "dataset-a", "version-a", limit=10, offset=0, sort_by="created_at", sort_order="asc"
        )
        assert "partition_output_versions" in sql
        assert "status = 'completed'" in sql
    for noun, sort_by in (
        ("assets", "source_asset_id"),
        ("bands", "display_order"),
        ("publications", "requested_at"),
    ):
        sql, _params = store._detail_query(
            noun, "dataset-a", None, limit=10, offset=0, sort_by=sort_by, sort_order="asc"
        )
        assert "status = 'completed'" not in sql

    memory = InMemoryPartitionDomainStore()
    request = _request()
    version = memory.start_output(request, request.datasets[0], "task-a")
    row = {
        "output_id": "tile-a",
        "dataset_id": "dataset-a",
        "output_version": version,
        "created_at": "2026-07-01T00:00:00Z",
    }
    memory.tiles["tile-a"] = dict(row)
    memory.indexes["index-a"] = dict(row, output_id="index-a")
    memory.grid_cells["cell-a"] = dict(row, output_id="cell-a")
    detail_kwargs = {"limit": 10, "offset": 0, "sort_by": "created_at", "sort_order": "asc"}
    assert memory.list_tiles("dataset-a", version, **detail_kwargs) == []
    assert memory.list_indexes("dataset-a", version, **detail_kwargs) == []
    assert memory.list_grid_cells("dataset-a", version, **detail_kwargs) == []
    assert memory.count_tiles("dataset-a", version) == 0
    cleanup = memory.get_output_cleanup_state("dataset-a", version)
    assert cleanup is not None and cleanup["status"] == "staging"
    memory.fail_output("dataset-a", version, error_code="partition_execution_failed", error_message="failed")
    assert memory.list_tiles("dataset-a", version, **detail_kwargs) == []
    assert memory.get_output_cleanup_state("dataset-a", version)["status"] == "failed"
