"""Actual OpenGauss pagination regression for dataset detail relations.

Rows written in one partition transaction share ``created_at``. Pagination is
only deterministic when every detail query has a unique tie-breaker, otherwise
OFFSET pages can silently duplicate one row and drop another.
"""

from __future__ import annotations

import os
from uuid import uuid4

import psycopg
import pytest

from cube_web.services.dataset_management import OpenGaussDatasetManagementRepository

pytestmark = pytest.mark.dataset_management_opengauss


@pytest.fixture(scope="module")
def dsn() -> str:
    value = os.getenv("CUBE_WEB_POSTGRES_DSN", "").strip()
    if not value:
        pytest.fail("OpenGauss dataset management tests require CUBE_WEB_POSTGRES_DSN")
    with psycopg.connect(value, connect_timeout=5) as connection:
        assert connection.execute("SELECT 1").fetchone() == (1,)
    return value


@pytest.fixture
def tied_detail_dataset(dsn):
    token = uuid4().hex
    ids = {
        "dataset_id": f"dm-page-dataset-{token}",
        "batch_id": f"dm-page-batch-{token}",
        "task_id": f"dm-page-task-{token}",
        "output_version": f"dm-page-version-{token}",
        "asset_id": f"dm-page-asset-{token}",
        "band_code": "B1",
    }
    total = 125
    created_at = "2026-01-01T00:00:00+00:00"
    with psycopg.connect(dsn) as connection:
        connection.execute(
            "INSERT INTO partition_batches (batch_id,batch_name,data_type,source_schema,normalized_payload,status) "
            "VALUES (%s,%s,'optical','{}'::jsonb,'{}'::jsonb,'running')",
            (ids["batch_id"], ids["batch_id"]),
        )
        connection.execute(
            "INSERT INTO partition_job_attempts (task_id,batch_id,asset_ids,operation,status,attempt_no,payload) "
            "VALUES (%s,%s,'{}'::text[],'run','completed',1,'{}'::jsonb)",
            (ids["task_id"], ids["batch_id"]),
        )
        connection.execute(
            "INSERT INTO datasets (dataset_id,dataset_code,dataset_title,data_type) VALUES (%s,%s,%s,'optical')",
            (ids["dataset_id"], ids["dataset_id"], ids["dataset_id"]),
        )
        connection.execute(
            "INSERT INTO partition_output_versions "
            "(dataset_id,output_version,task_id,grid_type,requested_grid_level,requested_grid_level_name,"
            "partition_method,status,object_prefix,completed_at) "
            "VALUES (%s,%s,%s,'geohash',4,'Geohash precision 4','logical','completed',%s,now())",
            (ids["dataset_id"], ids["output_version"], ids["task_id"], f"partition/{ids['dataset_id']}/"),
        )
        connection.execute(
            "INSERT INTO partition_datasets "
            "(dataset_id,batch_id,dataset_code,dataset_title,data_type,grid_type,requested_grid_level,"
            "requested_grid_level_name,partition_method,cover_mode,partition_status,partition_completed_at,"
            "current_output_version) "
            "VALUES (%s,%s,%s,%s,'optical','geohash',4,'Geohash precision 4','logical','intersect',"
            "'completed',now(),%s)",
            (ids["dataset_id"], ids["batch_id"], ids["dataset_id"], ids["dataset_id"], ids["output_version"]),
        )
        connection.execute(
            "INSERT INTO partition_dataset_assets "
            "(dataset_id,source_asset_id,cog_uri,source_uri,source_kind,source_format,checksum) "
            "VALUES (%s,%s,%s,%s,'cog','cog',%s)",
            (ids["dataset_id"], ids["asset_id"], "s3://cube/source/page.tif",
             "s3://cube/source/page.tif", "a" * 64),
        )
        connection.execute(
            "INSERT INTO partition_dataset_bands "
            "(dataset_id,source_asset_id,band_code,band_name,band_type,display_order) "
            "VALUES (%s,%s,%s,%s,'spectral',0)",
            (ids["dataset_id"], ids["asset_id"], ids["band_code"], ids["band_code"]),
        )
        for number in range(total):
            space_code = f"wx4g{number:05d}"
            connection.execute(
                "INSERT INTO partition_tiles "
                "(output_id,dataset_id,output_version,source_asset_id,band_code,grid_type,grid_level,"
                "grid_level_name,space_code,time_bucket,tile_uri,tile_kind,status,created_at) "
                "VALUES (%s,%s,%s,%s,%s,'geohash',4,'Geohash precision 4',%s,'2026-01-01',%s,"
                "'logical_reference','ready',%s)",
                (f"tile-page-{token}-{number:03d}", ids["dataset_id"], ids["output_version"],
                 ids["asset_id"], ids["band_code"], space_code,
                 f"s3://cube/source/page.tif#window=0,0,1,1", created_at),
            )
            connection.execute(
                "INSERT INTO partition_indexes "
                "(output_id,dataset_id,output_version,source_asset_id,band_code,acquisition_time,time_bucket,"
                "grid_type,grid_level,grid_level_name,space_code,st_code,value_ref_uri,created_at) "
                "VALUES (%s,%s,%s,%s,%s,%s,'2026-01-01','geohash',4,'Geohash precision 4',%s,%s,%s,%s)",
                (f"index-page-{token}-{number:03d}", ids["dataset_id"], ids["output_version"],
                 ids["asset_id"], ids["band_code"], created_at, space_code,
                 f"{space_code}-2026", f"s3://cube/source/page.tif#window=0,0,1,1", created_at),
            )
        connection.commit()
    ids["total"] = total
    try:
        yield ids
    finally:
        with psycopg.connect(dsn) as connection:
            connection.execute("DELETE FROM partition_indexes WHERE dataset_id=%s", (ids["dataset_id"],))
            connection.execute("DELETE FROM partition_tiles WHERE dataset_id=%s", (ids["dataset_id"],))
            connection.execute("DELETE FROM partition_dataset_bands WHERE dataset_id=%s", (ids["dataset_id"],))
            connection.execute("DELETE FROM partition_dataset_assets WHERE dataset_id=%s", (ids["dataset_id"],))
            connection.execute("DELETE FROM partition_datasets WHERE dataset_id=%s", (ids["dataset_id"],))
            connection.execute("DELETE FROM partition_output_versions WHERE dataset_id=%s", (ids["dataset_id"],))
            connection.execute("DELETE FROM partition_job_attempts WHERE task_id=%s", (ids["task_id"],))
            connection.execute("DELETE FROM partition_batches WHERE batch_id=%s", (ids["batch_id"],))
            connection.execute("DELETE FROM datasets WHERE dataset_id=%s", (ids["dataset_id"],))
            connection.commit()


def test_tile_and_index_detail_pagination_is_unique_when_created_at_ties(dsn, tied_detail_dataset) -> None:
    ids = tied_detail_dataset
    repository = OpenGaussDatasetManagementRepository(dsn)
    page_size = 25

    for detail, expected_prefix in (("tiles", "tile-page-"), ("indexes", "index-page-")):
        collected: list[str] = []
        page = 1
        while True:
            items, total = repository.list_detail(
                ids["dataset_id"], detail, limit=page_size, offset=(page - 1) * page_size
            )
            if page == 1:
                assert total == ids["total"]
            if not items:
                break
            collected.extend(str(row["output_id"]) for row in items)
            if len(collected) >= total:
                break
            page += 1
        expected = {
            f"{expected_prefix}{ids['dataset_id'].removeprefix('dm-page-dataset-')}-{number:03d}"
            for number in range(ids["total"])
        }
        assert len(collected) == ids["total"]
        assert len(set(collected)) == ids["total"]
        assert set(collected) == expected
