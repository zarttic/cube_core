"""Real OpenGauss + MinIO acceptance for planned logical chunk validation.

The test creates its own throwaway schema (``search_path`` on every connection)
and writes chunks only under a unique temporary partition prefix.  Connection
settings come exclusively from ``cube_split.runtime_config`` via
``CUBE_WEB_ENV_FILE``; without that environment file the test skips.
"""

from __future__ import annotations

import gzip
import json
import os
from hashlib import sha256
from io import BytesIO
from types import SimpleNamespace
from urllib.parse import urlparse
from uuid import uuid4

import pytest

from cube_web.services.partition_chunk_validation import LogicalChunkValidationError
from cube_web.services.partition_contracts import PartitionDatasetResult, make_output_version
from cube_web.services.partition_domain_schema import apply_schema
from cube_web.services.partition_domain_store import OpenGaussPartitionDomainStore


class _ScopedConnectionFactory:
    """Open a search_path-scoped connection for one store transaction."""

    def __init__(self, dsn: str, schema: str) -> None:
        self._dsn = dsn
        self._schema = schema
        self._connection = None

    def __call__(self):
        return self

    def __enter__(self):
        import psycopg

        connection = psycopg.connect(self._dsn, client_encoding="UTF8", connect_timeout=10)
        with connection.cursor() as cursor:
            cursor.execute(f'SET search_path TO "{self._schema}"')
        self._connection = connection
        return connection

    def __exit__(self, exc_type, exc, exc_tb):
        connection = self._connection
        self._connection = None
        if connection is None:
            return False
        try:
            if exc_type is not None:
                connection.rollback()
            else:
                connection.commit()
        finally:
            connection.close()
        return False


def _scoped_connect(dsn: str, schema: str):
    import psycopg

    connection = psycopg.connect(dsn, client_encoding="UTF8", connect_timeout=10)
    with connection.cursor() as cursor:
        cursor.execute(f'SET search_path TO "{schema}"')
    return connection


def _runtime_settings() -> tuple[str, object]:
    env_file = os.environ.get("CUBE_WEB_ENV_FILE")
    if not env_file or not os.path.exists(env_file):
        pytest.skip("CUBE_WEB_ENV_FILE is required for the isolated OpenGauss/MinIO validation test")
    pytest.importorskip("psycopg")
    pytest.importorskip("minio")
    from cube_split import runtime_config

    dsn = runtime_config.postgres_dsn()
    minio_settings = runtime_config.minio_settings()
    if not dsn:
        pytest.skip("runtime_config has no postgres DSN")
    if not minio_settings.endpoint or not minio_settings.access_key or not minio_settings.secret_key:
        pytest.skip("runtime_config has no MinIO endpoint/credentials")
    return dsn, minio_settings


def _request(batch_id: str, dataset_id: str) -> tuple[SimpleNamespace, SimpleNamespace]:
    asset = SimpleNamespace(
        source_asset_id="asset-a",
        cog_uri="s3://cube/source/a.tif",
        source_uri="s3://cube/source/a.tif",
        source_kind="cog",
        source_format="cog",
        checksum="a" * 64,
        bbox=(100.0, 20.0, 101.0, 21.0),
        crs="EPSG:4326",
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
        dataset_id=dataset_id,
        dataset_code=f"CODE-{dataset_id}",
        dataset_title=f"Title {dataset_id}",
        data_type="optical",
        product_type="L2A",
        assets=(asset,),
        bands=(band,),
        attributes={},
    )
    request = SimpleNamespace(
        batch_id=batch_id,
        grid_type="geohash",
        requested_grid_level=7,
        partition_method="logical",
        cover_mode="intersect",
        datasets=(dataset,),
    )
    return request, dataset


def _grid_cell(output_id: str, space_code: str) -> dict:
    return {
        "output_id": output_id,
        "grid_type": "geohash",
        "grid_level": 7,
        "space_code": space_code,
        "topology_code": f"topo:{space_code}",
        "bbox": [100.0, 20.0, 100.1, 20.1],
        "geometry": {"type": "Polygon", "coordinates": [[[100, 20], [100.1, 20], [100.1, 20.1], [100, 20]]]},
        "tile_count": 0,
        "index_count": 0,
    }


def _tile(output_id: str, space_code: str) -> dict:
    return {
        "output_id": output_id,
        "source_asset_id": "asset-a",
        "band_code": "B04",
        "grid_type": "geohash",
        "grid_level": 7,
        "space_code": space_code,
        "topology_code": f"topo:{space_code}",
        "time_bucket": "2026-07-01",
        "tile_uri": "s3://cube/source/a.tif",
        "tile_kind": "logical_reference",
        "bbox": [100.0, 20.0, 100.1, 20.1],
    }


def _index(output_id: str, space_code: str) -> dict:
    return {
        "output_id": output_id,
        "source_asset_id": "asset-a",
        "band_code": "B04",
        "acquisition_time": "2026-07-01T00:00:00Z",
        "time_bucket": "2026-07-01",
        "grid_type": "geohash",
        "grid_level": 7,
        "space_code": space_code,
        "topology_code": f"topo:{space_code}",
        "st_code": f"st-{space_code}",
        "value_ref_uri": "s3://cube/source/a.tif",
        "attributes": {},
    }


def _encode_chunk(rows: list[dict]) -> bytes:
    ordered = sorted(rows, key=lambda item: (item["kind"], item["row"]["output_id"]))
    content = b"".join(
        json.dumps(row, separators=(",", ":"), ensure_ascii=False, sort_keys=True).encode("utf-8") + b"\n"
        for row in ordered
    )
    return gzip.compress(content, mtime=0)


def _descriptor(dataset_id: str, version: str, chunk_id: str, bucket: str, body: bytes, counts: dict[str, int]) -> dict:
    return {
        "chunk_id": chunk_id,
        "object_uri": f"s3://{bucket}/partition/{dataset_id}/versions/{version}/logical-chunks/{chunk_id}.jsonl.gz",
        "checksum": sha256(body).hexdigest(),
        "byte_size": len(body),
        "grid_cell_count": counts.get("grid_cells", 0),
        "tile_count": counts.get("tiles", 0),
        "index_count": counts.get("indexes", 0),
    }


def _put_chunk(client, bucket: str, uri: str, body: bytes) -> str:
    parsed = urlparse(uri)
    key = parsed.path.lstrip("/")
    client.put_object(
        bucket,
        key,
        BytesIO(body),
        len(body),
        content_type="application/gzip",
        metadata={"checksum-sha256": sha256(body).hexdigest()},
    )
    return key


def _insert_rows(connection, dataset_id: str, version: str, rows_by_kind: dict[str, dict[str, dict]]) -> None:
    from cube_split.jobs.logical_row_writer import TARGET_COLUMNS, row_values

    with connection.cursor() as cursor:
        for kind in ("grid_cells", "tiles", "indexes"):
            table, columns = TARGET_COLUMNS[kind]
            names = ", ".join(columns)
            placeholders = ", ".join(["%s"] * len(columns))
            for row in rows_by_kind.get(kind, {}).values():
                cursor.execute(
                    f"INSERT INTO {table} ({names}) VALUES ({placeholders})",
                    row_values(kind, row, dataset_id, version),
                )


def test_planned_chunk_validation_rejects_tamper_and_missing_on_isolated_schema() -> None:
    dsn, settings = _runtime_settings()
    from minio import Minio

    token = uuid4().hex
    schema = f"p32_validation_{token[:16]}"
    dataset_id = f"p32-dataset-{token[:12]}"
    batch_id = f"p32-batch-{token[:12]}"
    task_id = f"p32-task-{token[:12]}"
    version = make_output_version(dataset_id, task_id)
    prefix = f"partition/{dataset_id}/versions/{version}/"
    client = Minio(
        settings.endpoint,
        access_key=settings.access_key,
        secret_key=settings.secret_key,
        secure=settings.secure,
    )
    written_keys: set[str] = set()
    connection = None
    try:
        import psycopg

        with psycopg.connect(dsn, client_encoding="UTF8", connect_timeout=10) as admin:
            admin.execute(f'CREATE SCHEMA "{schema}"')
            admin.commit()
        connection = _scoped_connect(dsn, schema)
        with connection.cursor() as cursor:
            cursor.execute("CREATE TABLE partition_batches (batch_id TEXT PRIMARY KEY)")
            cursor.execute(
                "CREATE TABLE partition_job_attempts ("
                "task_id TEXT PRIMARY KEY, batch_id TEXT, status TEXT, payload JSONB, "
                "created_at TIMESTAMPTZ NOT NULL DEFAULT now())"
            )
        connection.commit()
        apply_schema(connection)
        apply_schema(connection)
        request, dataset = _request(batch_id, dataset_id)
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO partition_batches (batch_id) VALUES (%s)", (batch_id,))
            cursor.execute(
                "INSERT INTO partition_job_attempts (task_id,batch_id,status,payload) VALUES (%s,%s,'running',%s::jsonb)",
                (task_id, batch_id, json.dumps({
                    "strict_partition_request": True,
                    "datasets": [{"dataset_id": dataset_id}],
                })),
            )
        connection.commit()

        factory = _ScopedConnectionFactory(dsn, schema)
        store = OpenGaussPartitionDomainStore(connection_factory=factory)
        started = store.start_output(request, dataset, task_id)
        assert started == version

        cell_a = _grid_cell("cell-a", "cell-a")
        cell_b = _grid_cell("cell-b", "cell-b")
        tile_a = _tile("tile-a", "cell-a")
        tile_b = _tile("tile-b", "cell-b")
        index_a = _index("index-a", "cell-a")
        index_b = _index("index-b", "cell-b")
        chunk_rows = {
            "chunk-a": [
                {"kind": "grid_cells", "row": cell_a},
                {"kind": "tiles", "row": tile_a},
                {"kind": "indexes", "row": index_a},
            ],
            "chunk-b": [
                {"kind": "grid_cells", "row": cell_a},
                {"kind": "grid_cells", "row": cell_b},
                {"kind": "tiles", "row": tile_b},
                {"kind": "indexes", "row": index_b},
            ],
        }
        bodies = {chunk_id: _encode_chunk(rows) for chunk_id, rows in chunk_rows.items()}
        counts = {
            chunk_id: {
                kind: sum(1 for item in rows if item["kind"] == kind)
                for kind in ("grid_cells", "tiles", "indexes")
            }
            for chunk_id, rows in chunk_rows.items()
        }
        descriptors: list[dict] = []
        for chunk_id in ("chunk-a", "chunk-b"):
            descriptor = _descriptor(dataset_id, version, chunk_id, settings.bucket, bodies[chunk_id], counts[chunk_id])
            descriptors.append(descriptor)
            written_keys.add(_put_chunk(client, settings.bucket, descriptor["object_uri"], bodies[chunk_id]))

        result = PartitionDatasetResult.model_validate({
            "dataset_id": dataset_id,
            "task_id": task_id,
            "output_version": version,
            "grid_type": "geohash",
            "requested_grid_level": 7,
            "partition_method": "logical",
            "execution_engine": "ray",
            "object_prefix": prefix,
            "tiles": [],
            "indexes": [],
            "grid_cells": [],
            "chunks": descriptors,
            "planned_chunk_ids": ["chunk-a", "chunk-b"],
        })
        rows_by_kind: dict[str, dict[str, dict]] = {}
        for rows in chunk_rows.values():
            for item in rows:
                rows_by_kind.setdefault(item["kind"], {}).setdefault(item["row"]["output_id"], item["row"])
        _insert_rows(connection, dataset_id, version, rows_by_kind)
        connection.commit()

        store.record_output_chunks(result)
        store.verify_output_chunks(result)
        store.verify_planned_output(result)

        # Tampered MinIO bytes keep the manifest checksum/size and must fail.
        tampered_body = _encode_chunk(chunk_rows["chunk-a"] + [{"kind": "tiles", "row": _tile("tile-tampered", "cell-a")}])
        tampered_key = _put_chunk(client, settings.bucket, descriptors[0]["object_uri"], tampered_body)
        written_keys.add(tampered_key)
        with pytest.raises(LogicalChunkValidationError, match="sha256 mismatch|size mismatch"):
            store.verify_planned_output(result)
        _put_chunk(client, settings.bucket, descriptors[0]["object_uri"], bodies["chunk-a"])

        # Missing DB row must fail the per-table output_id set comparison.
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM partition_tiles WHERE dataset_id=%s AND output_version=%s AND output_id=%s", (dataset_id, version, "tile-b"))
        connection.commit()
        with pytest.raises(LogicalChunkValidationError, match="missing from partition_tiles"):
            store.verify_planned_output(result)
        from cube_split.jobs.logical_row_writer import TARGET_COLUMNS, row_values

        table, columns = TARGET_COLUMNS["tiles"]
        with connection.cursor() as cursor:
            cursor.execute(
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))})",
                row_values("tiles", tile_b, dataset_id, version),
            )
        connection.commit()

        # Extra DB row with the same version must fail as well.
        extra_tile = {**tile_b, "output_id": "tile-extra", "space_code": "cell-extra", "topology_code": "topo:cell-extra"}
        with connection.cursor() as cursor:
            cursor.execute(
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))})",
                row_values("tiles", extra_tile, dataset_id, version),
            )
        connection.commit()
        with pytest.raises(LogicalChunkValidationError, match="unexpected rows in partition_tiles"):
            store.verify_planned_output(result)
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM partition_tiles WHERE output_id=%s", ("tile-extra",))
        connection.commit()

        # Missing manifest chunk must fail the planned-id set check.
        with connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM partition_output_chunks WHERE dataset_id=%s AND output_version=%s AND chunk_id=%s",
                (dataset_id, version, "chunk-b"),
            )
        connection.commit()
        with pytest.raises(LogicalChunkValidationError, match="manifest does not match planned ids"):
            store.verify_planned_output(result)
        manifest_row = descriptors[1]
        with connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO partition_output_chunks (dataset_id,output_version,chunk_id,object_uri,checksum,byte_size,"
                "grid_cell_count,tile_count,index_count,status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,'verified')",
                (
                    dataset_id, version, manifest_row["chunk_id"], manifest_row["object_uri"],
                    manifest_row["checksum"], manifest_row["byte_size"], manifest_row["grid_cell_count"],
                    manifest_row["tile_count"], manifest_row["index_count"],
                ),
            )
        connection.commit()
        store.verify_planned_output(result)

        # Missing MinIO object must fail the real-content read.
        parsed = urlparse(descriptors[1]["object_uri"])
        key = parsed.path.lstrip("/")
        client.remove_object(settings.bucket, key)
        with pytest.raises(LogicalChunkValidationError, match="object is missing"):
            store.verify_planned_output(result)
        _put_chunk(client, settings.bucket, descriptors[1]["object_uri"], bodies["chunk-b"])

        store.verify_planned_output(result)
        committed = store.complete_output(result)
        assert committed["status"] == "completed"
        assert committed["counts"] == {"tiles": 2, "indexes": 2, "grid_cells": 2}

        # A failed version must stay failed under the real version-row lock.
        failed_task = f"p32-task-failed-{token[:12]}"
        with connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO partition_job_attempts (task_id,batch_id,status,payload) VALUES (%s,%s,'running',%s::jsonb)",
                (failed_task, batch_id, json.dumps({
                    "strict_partition_request": True,
                    "datasets": [{"dataset_id": dataset_id}],
                })),
            )
        connection.commit()
        failed_version = store.start_output(request, dataset, failed_task)
        store.fail_output(
            dataset_id,
            failed_version,
            error_code="partition_cancelled",
            error_message="cancelled",
        )
        failed_result = result.model_copy(update={
            "task_id": failed_task,
            "output_version": failed_version,
            "object_prefix": f"partition/{dataset_id}/versions/{failed_version}/",
            "chunks": (),
            "planned_chunk_ids": (),
        })
        with pytest.raises(RuntimeError, match="not staging"):
            store.verify_planned_output(failed_result)
        with pytest.raises(RuntimeError, match="not staging"):
            store.complete_output(failed_result)
        with pytest.raises(RuntimeError, match="not staging"):
            store.start_output(request, dataset, failed_task)

        # A cancelled attempt still owning a staging row cannot be committed.
        cancelled_task = f"p32-task-cancelled-{token[:12]}"
        with connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO partition_job_attempts (task_id,batch_id,status,payload) VALUES (%s,%s,'cancel_requested',%s::jsonb)",
                (cancelled_task, batch_id, json.dumps({
                    "strict_partition_request": True,
                    "datasets": [{"dataset_id": dataset_id}],
                })),
            )
        connection.commit()
        cancelled_version = store.start_output(request, dataset, cancelled_task)
        cancelled_result = result.model_copy(update={
            "task_id": cancelled_task,
            "output_version": cancelled_version,
            "object_prefix": f"partition/{dataset_id}/versions/{cancelled_version}/",
            "chunks": (),
            "planned_chunk_ids": (),
        })
        with pytest.raises(RuntimeError, match="cancelled"):
            store.verify_planned_output(cancelled_result)
        with pytest.raises(RuntimeError, match="cancelled"):
            store.complete_output(cancelled_result)
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        try:
            import psycopg

            with psycopg.connect(dsn, client_encoding="UTF8", connect_timeout=10) as admin:
                admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                admin.commit()
        except Exception:
            pass
        try:
            for item in client.list_objects(settings.bucket, prefix=prefix, recursive=True):
                client.remove_object(settings.bucket, item.object_name)
            for key in written_keys:
                try:
                    client.remove_object(settings.bucket, key)
                except Exception:
                    pass
        except Exception:
            pass
