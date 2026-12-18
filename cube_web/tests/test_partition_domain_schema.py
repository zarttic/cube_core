import os
from uuid import uuid4

import pytest

from cube_web.services.partition_domain_schema import (
    NEW_DOMAIN_TABLES,
    PARTITION_DOMAIN_SCHEMA_VERSION,
    TASK_SCHEDULER_TABLES,
    apply_schema,
    schema_statements,
)


def test_domain_schema_contains_versioned_tables_and_quality_handoff() -> None:
    sql = "\n".join(schema_statements()).lower()
    assert PARTITION_DOMAIN_SCHEMA_VERSION == "2026-08-09-partition-domain-v4"
    assert NEW_DOMAIN_TABLES == {
        "partition_datasets", "partition_dataset_assets", "partition_dataset_bands",
        "partition_output_versions", "partition_output_chunks", "partition_logical_staging_rows", "partition_tiles", "partition_indexes", "partition_grid_cells",
        "partition_quality_runs", "partition_quality_results", "partition_quality_errors",
        "partition_quality_warn_approvals", "partition_publications", "partition_domain_outbox",
        "partition_domain_schema_version",
    }
    assert TASK_SCHEDULER_TABLES == {"partition_batches", "partition_assets", "partition_job_attempts"}
    for column in ("current_quality_run_id", "quality_status", "quality_sequence", "quality_error_count", "quality_warning_count"):
        assert column in sql
    assert "trigger_event_id uuid null unique" in sql
    assert "foreign key (trigger_event_id)" not in sql
    assert "unique (dataset_id, output_version, event_type)" in sql
    assert "deferrable initially deferred" in sql
    assert "status in ('publishing','active','withdrawing','failed','withdrawn')" in sql
    assert "desired_action in ('activate','withdraw')" in sql
    assert "uq_partition_publication_live_snapshot" in sql
    assert "source_uri text not null" in sql
    assert "source_format text not null default 'cog'" in sql
    assert "source_format in ('cog','netcdf','hdf5','sif')" in sql
    assert "drop constraint if exists partition_dataset_assets_check" in sql
    assert "alter table partition_indexes add column if not exists attributes jsonb" in sql
    assert "publication_status text not null default 'pending'" in sql
    assert "publication_status in ('pending','published','revoked')" in sql
    assert "idx_partition_tiles_searchable" in sql


def test_assets_create_statement_keeps_inline_checks_without_duplicate_names() -> None:
    create = next(
        statement.lower()
        for statement in schema_statements()
        if "create table if not exists partition_dataset_assets" in statement.lower()
    )
    assert "source_uri text not null check (source_uri like 's3://%')" in create
    assert "source_kind text not null default 'cog' check (source_kind in ('cog','raw'))" in create
    assert "source_format text not null default 'cog' check (source_format in ('cog','netcdf','hdf5','sif'))" in create
    assert "constraint partition_dataset_assets_source_format_check" not in create
    assert "constraint partition_dataset_assets_source_contract_check" not in create


def _real_schema_dsn() -> str:
    env_file = os.environ.get("CUBE_WEB_ENV_FILE")
    if not env_file or not os.path.exists(env_file):
        pytest.skip("CUBE_WEB_ENV_FILE is required for the isolated OpenGauss schema test")
    pytest.importorskip("psycopg")
    from cube_split import runtime_config

    dsn = runtime_config.postgres_dsn()
    if not dsn:
        pytest.skip("runtime_config has no postgres DSN")
    return dsn


def test_partition_assets_schema_initializes_twice_and_enforces_formats() -> None:
    dsn = _real_schema_dsn()
    import psycopg

    token = uuid4().hex[:12]
    schema = f"p42_schema_{token}"
    connection = None
    try:
        with psycopg.connect(dsn, client_encoding="UTF8", connect_timeout=10) as admin:
            admin.execute(f'CREATE SCHEMA "{schema}"')
            admin.commit()
        connection = psycopg.connect(dsn, client_encoding="UTF8", connect_timeout=10)
        connection.execute(f'SET search_path TO "{schema}"')
        connection.execute("CREATE TABLE partition_batches (batch_id TEXT PRIMARY KEY)")
        connection.execute(
            "CREATE TABLE partition_job_attempts (task_id TEXT PRIMARY KEY, batch_id TEXT)"
        )
        connection.commit()

        apply_schema(connection)
        apply_schema(connection)

        constraint_rows = connection.execute(
            "SELECT conname FROM pg_constraint WHERE conrelid = 'partition_dataset_assets'::regclass"
        ).fetchall()
        constraint_names = {str(row[0]) for row in constraint_rows}
        assert {
            "partition_dataset_assets_source_format_check",
            "partition_dataset_assets_source_kind_check",
            "partition_dataset_assets_source_contract_check",
            "partition_dataset_assets_source_uri_s3",
        } <= constraint_names

        connection.execute("INSERT INTO partition_batches (batch_id) VALUES ('batch-schema')")
        connection.execute(
            "INSERT INTO partition_datasets (dataset_id,batch_id,dataset_code,dataset_title,data_type,"
            "grid_type,requested_grid_level,requested_grid_level_name,partition_method,cover_mode,partition_status) "
            "VALUES ('dataset-schema','batch-schema','DS-SCHEMA','Schema test','optical','geohash',7,'7','logical','intersect','pending')"
        )
        connection.commit()

        def insert_asset(asset_id: str, kind: str, fmt: str, cog_uri: str | None, source_uri: str):
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        "INSERT INTO partition_dataset_assets "
                        "(dataset_id,source_asset_id,cog_uri,source_uri,source_kind,source_format) "
                        "VALUES ('dataset-schema',%s,%s,%s,%s,%s)",
                        (asset_id, cog_uri, source_uri, kind, fmt),
                    )
                connection.commit()
                return None
            except psycopg.Error as exc:
                connection.rollback()
                return str(exc)

        allowed = [
            ("cog", "cog", "s3://cube/source/cog.tif", "s3://cube/source/cog.tif"),
            ("raw", "netcdf", None, "s3://cube/source/raw.nc4"),
            ("raw", "hdf5", None, "s3://cube/source/raw.h5"),
            ("raw", "sif", None, "s3://cube/source/raw.nc"),
        ]
        for index, (kind, fmt, cog_uri, source_uri) in enumerate(allowed):
            assert insert_asset(f"asset-ok-{index}", kind, fmt, cog_uri, source_uri) is None

        rejected = [
            ("cog", "netcdf", "s3://cube/source/cog.tif", "s3://cube/source/cog.tif"),
            ("raw", "cog", None, "s3://cube/source/raw.tif"),
            ("raw", "tiff", None, "s3://cube/source/raw.tiff"),
            ("unknown", "cog", None, "s3://cube/source/unknown.tif"),
            ("cog", "cog", None, "s3://cube/source/cog.tif"),
            ("raw", "netcdf", None, "local/source.nc4"),
        ]
        for index, (kind, fmt, cog_uri, source_uri) in enumerate(rejected):
            error = insert_asset(f"asset-bad-{index}", kind, fmt, cog_uri, source_uri)
            assert error is not None
            assert "partition_dataset_assets_" in error
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        try:
            import psycopg as admin_psycopg

            with admin_psycopg.connect(dsn, client_encoding="UTF8", connect_timeout=10) as admin:
                admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                admin.commit()
        except Exception:
            pass


def test_quality_handoff_has_required_columns_and_no_unpublished_row() -> None:
    statements = schema_statements()
    expected = {
        "partition_quality_results": {"quality_run_id", "dataset_id", "output_version", "rule_code", "status", "finding_count", "error_count", "warning_count", "metrics", "execution_error", "started_at", "completed_at"},
        "partition_quality_errors": {"quality_error_id", "quality_run_id", "dataset_id", "output_version", "rule_code", "source_asset_id", "tile_id", "index_id", "output_id", "row_number", "field_name", "error_code", "message", "context", "created_at"},
        "partition_quality_warn_approvals": {"approval_id", "dataset_id", "output_version", "quality_run_id", "rule_set_version", "approved_by", "approved_at", "reason"},
        "partition_publications": {"publication_id", "dataset_id", "output_version", "quality_run_id", "status", "desired_action", "service_version_id", "requested_by", "requested_at", "activated_at", "failure", "withdrawn_by", "withdrawn_at", "withdrawal_reason", "attempt_count", "available_at", "claimed_at", "claimed_by", "last_error", "created_at", "updated_at"},
    }
    for table, columns in expected.items():
        statement = next(item.lower() for item in statements if f"create table if not exists {table}" in item.lower())
        assert columns <= set(statement.replace("(", " ").replace(")", " ").replace(",", " ").split()) | {column for column in columns if column in statement}
    publication = next(item.lower() for item in statements if "create table if not exists partition_publications" in item.lower())
    assert "'published'" not in publication
    assert "'unpublished'" not in publication
