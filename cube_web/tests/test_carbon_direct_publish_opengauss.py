"""Real OpenGauss + MinIO acceptance for carbon-direct publication.

Runs only when explicit test environment variables are provided; creates a
throwaway schema and unique object prefixes and removes both at the end.
"""

from __future__ import annotations

import json
import os
from io import BytesIO
from types import SimpleNamespace
from uuid import uuid4

import pytest


def _settings():
    dsn = os.environ.get("CUBE_WEB_POSTGRES_DSN")
    endpoint = os.environ.get("CUBE_WEB_MINIO_ENDPOINT")
    access = os.environ.get("CUBE_WEB_MINIO_ACCESS_KEY")
    secret = os.environ.get("CUBE_WEB_MINIO_SECRET_KEY")
    bucket = os.environ.get("CUBE_WEB_MINIO_BUCKET")
    secure = str(os.environ.get("CUBE_WEB_MINIO_SECURE", "0")).lower() in {"1", "true", "yes"}
    if not all((dsn, endpoint, access, secret, bucket)):
        pytest.skip("carbon-direct real OpenGauss/MinIO test requires explicit environment variables")
    pytest.importorskip("psycopg")
    pytest.importorskip("minio")
    return dsn, SimpleNamespace(endpoint=endpoint, access_key=access, secret_key=secret, bucket=bucket, secure=secure)


class _ScopedConnectionFactory:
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


def _carbon_request_and_dataset(batch_id: str, dataset_id: str):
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
    bands = tuple(
        SimpleNamespace(
            source_asset_id="asset-a",
            band_code=code,
            band_name=code,
            band_type="spectral",
            unit=None,
            display_order=index,
            attributes={},
        )
        for index, code in enumerate(("xco2", "sif"))
    )
    dataset = SimpleNamespace(
        dataset_id=dataset_id,
        dataset_code=f"CODE-{dataset_id}",
        dataset_title=f"Title {dataset_id}",
        data_type="carbon",
        product_type="xco2",
        assets=(asset,),
        bands=bands,
        attributes={},
    )
    request = SimpleNamespace(
        batch_id=batch_id,
        grid_type="isea4h",
        requested_grid_level=6,
        partition_method="logical",
        cover_mode="intersect",
        datasets=(dataset,),
    )
    return request, dataset


def _worker_rows() -> tuple[dict, dict]:
    cell = {
        "output_id": "cell-a",
        "grid_type": "isea4h",
        "grid_level": 6,
        "space_code": "space-a",
        "topology_code": None,
        "bbox": [100.0, 20.0, 100.1, 20.1],
        "geometry": {"type": "Polygon", "coordinates": []},
    }
    tiles = []
    indexes = []
    for band in ("xco2", "sif"):
        tile_id = f"tile-{band}"
        tiles.append({
            "output_id": tile_id,
            "source_asset_id": "asset-a",
            "band_code": band,
            "grid_type": "isea4h",
            "grid_level": 6,
            "space_code": "space-a",
            "topology_code": None,
            "time_bucket": "20260701-000000000",
            "tile_uri": "s3://cube/source/a.nc4",
            "tile_kind": "logical_reference",
            "bbox": [100.0, 20.0, 100.1, 20.1],
            "byte_size": 10,
            "checksum": "c" * 64,
        })
        indexes.append({
            "output_id": f"{tile_id}-index",
            "tile_output_id": None,
            "source_asset_id": "asset-a",
            "band_code": band,
            "acquisition_time": "2026-07-01T00:00:00Z",
            "time_bucket": "20260701-000000000",
            "grid_type": "isea4h",
            "grid_level": 6,
            "space_code": "space-a",
            "topology_code": None,
            "st_code": "st-a",
            "value_ref_uri": "s3://cube/source/a.nc4",
            "attributes": {"measurement": band},
        })
    return {"tiles": tiles, "indexes": indexes, "grid_cells": [cell]}, cell


def test_carbon_direct_publish_requires_complete_grid_and_atomic_completion() -> None:
    dsn, settings = _settings()
    from minio import Minio

    from cube_split.jobs.carbon_chunk_writer import (
        _band_grid_cells,
        _build_chunk,
        _manifest_object_key,
        _object_key,
        _prepare_bands,
    )
    from cube_split.jobs.logical_row_writer import row_values
    from cube_web.services.dataset_management import OpenGaussDatasetManagementRepository
    from cube_web.services.partition_chunk_validation import LogicalChunkValidationError
    from cube_web.services.partition_contracts import PartitionDatasetResult, make_output_version
    from cube_web.services.partition_domain_schema import apply_schema
    from cube_web.services.partition_domain_store import OpenGaussPartitionDomainStore

    token = uuid4().hex
    schema = f"cgpub_carbon_{token[:16]}"
    dataset_id = f"cgpub-dataset-{token[:12]}"
    batch_id = f"cgpub-batch-{token[:12]}"
    task_id = f"cgpub-task-{token[:12]}"
    version = make_output_version(dataset_id, task_id)
    bucket = settings.bucket
    client = Minio(
        settings.endpoint,
        access_key=settings.access_key,
        secret_key=settings.secret_key,
        secure=settings.secure,
    )
    written_keys: list[str] = []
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
        with connection.cursor() as cursor:
            cursor.execute(
                "CREATE TABLE datasets (dataset_id TEXT PRIMARY KEY, attributes JSONB NOT NULL DEFAULT '{}'::jsonb)"
            )
            cursor.execute(
                "CREATE TABLE partition_run_scenes ("
                "partition_run_id TEXT, scene_id TEXT, output_version TEXT, dataset_id TEXT, "
                "grid_config JSONB, created_at TIMESTAMPTZ NOT NULL DEFAULT now())"
            )
            cursor.execute("INSERT INTO datasets (dataset_id) VALUES (%s)", (dataset_id,))
        connection.commit()
        management_repository = OpenGaussDatasetManagementRepository(
            None, connection_factory=_ScopedConnectionFactory(dsn, schema)
        )

        request, dataset = _carbon_request_and_dataset(batch_id, dataset_id)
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
        store = OpenGaussPartitionDomainStore(connection_factory=_ScopedConnectionFactory(dsn, schema))
        assert store.start_output(request, dataset, task_id) == version

        inline_result, base_cell = _worker_rows()
        payload_value = {
            "dataset": {
                "dataset_id": dataset_id,
                "data_type": "carbon",
                "product_type": "xco2",
                "assets": [{
                    "source_asset_id": "asset-a",
                    "source_uri": "s3://cube/source/a.nc4",
                    "source_kind": "raw",
                    "source_format": "netcdf",
                    "checksum": "a" * 64,
                }],
                "bands": [
                    {"source_asset_id": "asset-a", "band_code": "xco2"},
                    {"source_asset_id": "asset-a", "band_code": "sif"},
                ],
            },
            "task_id": task_id,
            "output_version": version,
            "grid_type": "isea4h",
            "requested_grid_level": 6,
            "time_granularity": "day",
            "max_cells_per_asset": 0,
            "max_observations": None,
        }
        bands, tiles_by_band, indexes_by_band, cells, cell_map = _prepare_bands(payload_value, inline_result)
        descriptors = []
        grid_cells: list[dict] = []
        for band_code in bands:
            tiles = list(tiles_by_band[band_code].values())
            indexes = list(indexes_by_band[band_code].values())
            rows = [{"kind": "tiles", "row": row} for row in tiles] + [
                {"kind": "indexes", "row": row} for row in indexes
            ]
            (
                descriptor, body, metadata, _manifest, manifest_body, manifest_metadata, _receipt,
            ) = _build_chunk(
                value=payload_value,
                band_code=band_code,
                rows=rows,
                slice_bounds=[0, 1],
                source=payload_value["dataset"]["assets"][0],
            )
            descriptors.append(descriptor)
            chunk_key = _object_key(dataset_id, version, str(descriptor["chunk_id"]))
            manifest_key = _manifest_object_key(dataset_id, version, str(descriptor["chunk_id"]))
            client.put_object(
                bucket, chunk_key, BytesIO(body), len(body), content_type="application/gzip", metadata=metadata
            )
            client.put_object(
                bucket, manifest_key, BytesIO(manifest_body), len(manifest_body),
                content_type="application/gzip", metadata=manifest_metadata,
            )
            written_keys.extend([chunk_key, manifest_key])
            grid_cells.extend(_band_grid_cells(cells, cell_map, tiles=tiles_by_band[band_code], indexes=indexes_by_band[band_code]))
        merged_cells = list({str(cell["output_id"]): cell for cell in grid_cells}.values())
        for cell in merged_cells:
            cell["tile_count"] = 2
            cell["index_count"] = 2

        with connection.cursor() as cursor:
            for kind, by_band in (("tiles", tiles_by_band), ("indexes", indexes_by_band)):
                for rows in by_band.values():
                    for row in rows.values():
                        table = "partition_tiles" if kind == "tiles" else "partition_indexes"
                        columns = (
                            "output_id", "dataset_id", "output_version", "source_asset_id", "band_code",
                            "grid_type", "grid_level", "grid_level_name", "space_code", "topology_code",
                            "time_bucket", "tile_uri", "tile_kind", "bbox", "width", "height", "byte_size",
                            "checksum", "status",
                        ) if kind == "tiles" else (
                            "output_id", "dataset_id", "output_version", "tile_output_id", "source_asset_id",
                            "band_code", "acquisition_time", "time_bucket", "grid_type", "grid_level",
                            "grid_level_name", "topology_code", "space_code", "st_code", "window_col_off",
                            "window_row_off", "window_width", "window_height", "value_ref_uri", "attributes",
                        )
                        names = ", ".join(columns)
                        placeholders = ", ".join(["%s"] * len(columns))
                        cursor.execute(
                            f"INSERT INTO {table} ({names}) VALUES ({placeholders})",
                            row_values(kind, row, dataset_id, version),
                        )
        connection.commit()

        result = PartitionDatasetResult.model_validate({
            "dataset_id": dataset_id,
            "task_id": task_id,
            "output_version": version,
            "grid_type": "isea4h",
            "requested_grid_level": 6,
            "partition_method": "logical",
            "execution_engine": "ray",
            "object_prefix": f"partition/{dataset_id}/versions/{version}/",
            "tiles": [],
            "indexes": [],
            "grid_cells": merged_cells,
            "chunks": descriptors,
            "planned_chunk_ids": [descriptor["chunk_id"] for descriptor in descriptors],
        })
        store.record_output_chunks(result)
        # Retried driver receipts are idempotent: re-record/re-verify the same immutable chunks.
        store.record_output_chunks(result)
        store.verify_output_chunks(result)
        store.verify_output_chunks(result)
        store.verify_planned_output(result)

        # Direct-written rows exist, but staging version must stay invisible to detail reads.
        with store.transaction() as tx:
            with tx.cursor() as cursor:
                cursor.execute("SELECT count(*) FROM partition_tiles WHERE dataset_id=%s AND output_version=%s", (dataset_id, version))
                assert int(cursor.fetchone()[0]) == 2
        detail = {"limit": 10, "offset": 0, "sort_by": "created_at", "sort_order": "asc"}
        assert store.list_tiles(dataset_id, version, **detail) == []
        assert store.count_tiles(dataset_id, version) == 0
        for detail_name in ("tiles", "grid", "indexes"):
            items, total = management_repository.list_detail(dataset_id, detail_name, limit=10, offset=0)
            assert items == [] and total == 0, (detail_name, items, total)
        cleanup = store.get_output_cleanup_state(dataset_id, version)
        assert cleanup is not None and cleanup["status"] == "staging"
        assert len(cleanup["manifest"]) == 2

        # Bad grid-cell counts must roll back the whole completion transaction (no grid cell, no status change).
        bad_result = result.model_copy(update={
            "grid_cells": tuple(dict(cell, tile_count=99) for cell in merged_cells),
        })
        with pytest.raises(LogicalChunkValidationError, match="grid cell"):
            store.complete_output(bad_result)
        with store.transaction() as tx:
            with tx.cursor() as cursor:
                cursor.execute("SELECT status FROM partition_output_versions WHERE dataset_id=%s AND output_version=%s", (dataset_id, version))
                assert str(cursor.fetchone()[0]) == "staging"
                cursor.execute("SELECT count(*) FROM partition_grid_cells WHERE dataset_id=%s AND output_version=%s", (dataset_id, version))
                assert int(cursor.fetchone()[0]) == 0
                cursor.execute("SELECT count(*) FROM partition_domain_outbox WHERE dataset_id=%s AND output_version=%s", (dataset_id, version))
                assert int(cursor.fetchone()[0]) == 0
        assert store.list_tiles(dataset_id, version, **detail) == []

        # Extra target row must fail strict set matching.
        with connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO partition_tiles (output_id,dataset_id,output_version,source_asset_id,band_code,grid_type,grid_level,grid_level_name,space_code,topology_code,time_bucket,tile_uri,tile_kind,status) "
                "VALUES ('tile-extra',%s,%s,'asset-a','xco2','isea4h',6,'6','space-a',NULL,'bucket','s3://cube/source/a.nc4','logical_reference','ready')",
                (dataset_id, version),
            )
        connection.commit()
        with pytest.raises(LogicalChunkValidationError, match="unexpected carbon direct"):
            store.verify_planned_output(result)
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM partition_tiles WHERE output_id='tile-extra'")
        connection.commit()

        completed = store.complete_output(result)
        assert completed["status"] == "completed"
        assert int(completed["tile_count"]) == 2
        assert int(completed["index_count"]) == 2
        assert int(completed["grid_cell_count"]) == 1
        assert len(store.list_tiles(dataset_id, version, **detail)) == 2
        assert len(store.list_grid_cells(dataset_id, version, **detail)) == 1
        for detail_name, expected_total in (("tiles", 2), ("grid", 1), ("indexes", 2)):
            items, total = management_repository.list_detail(dataset_id, detail_name, limit=10, offset=0)
            assert total == expected_total, (detail_name, items, total)
            assert len(items) == expected_total
        # Idempotent retry returns completed without duplicating grid cells/outbox.
        assert store.complete_output(result)["status"] == "completed"
        with store.transaction() as tx:
            with tx.cursor() as cursor:
                cursor.execute("SELECT count(*) FROM partition_grid_cells WHERE dataset_id=%s AND output_version=%s", (dataset_id, version))
                assert int(cursor.fetchone()[0]) == 1
                cursor.execute("SELECT count(*) FROM partition_domain_outbox WHERE dataset_id=%s AND output_version=%s", (dataset_id, version))
                assert int(cursor.fetchone()[0]) == 1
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
        for key in written_keys:
            try:
                client.remove_object(bucket, key)
            except Exception:
                pass
