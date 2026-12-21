"""Real-database regressions for quality and partition-finalization ordering.

A quality run can finish either before or after ``update_partition_task``
projects the partition units to ``completed``.  Both orders must leave the same
output-version quality on every unit, an old/other output version must not
inherit that quality, and the projected units must unblock manual ingest.

Every test installs the production schema in a throw-away schema with a
schema-only ``search_path`` (no ``public`` fallback), uses the real repository,
domain store, quality worker, and ingest bridge, and drops the schema afterwards.
"""

from __future__ import annotations

import json
import os
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from cube_web.services import config_store, quality_worker
from cube_web.services.config_store import ConfigStore
from cube_web.services.partition_domain_schema import apply_schema
from cube_web.services.partition_domain_store import (
    OpenGaussPartitionDomainStore,
    get_partition_domain_store,
    set_partition_domain_store,
)
from cube_web.services.quality_contracts import RuleSnapshot
from cube_web.services.quality_ingest_bridge import request_manual_ingest
from cube_web.services.quality_repository import allocate_quality_run
from cube_web.services.quality_rules import RegisteredRule, RuleRegistry
from cube_web.services.quality_worker import claim_quality_runs, execute_quality_run
from cube_web.services.scene_domain_schema import apply_scene_domain_schema
from cube_web.services.scene_repository import OpenGaussSceneRepository

pytestmark = pytest.mark.quality_repository_opengauss

_RULE_CODE = "quality_partition_finalization_noop"
_RULE_VERSION = "1.0.0"


class _ScopedSession:
    """Commit/rollback and close one schema-scoped connection."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._connection = None

    def __enter__(self):
        self._connection = psycopg.connect(self._dsn, connect_timeout=10)
        return self._connection

    def __exit__(self, exc_type, exc, exc_tb):
        connection = self._connection
        self._connection = None
        if connection is not None:
            try:
                if exc_type is None:
                    connection.commit()
                else:
                    connection.rollback()
            finally:
                connection.close()
        return False


class _ScopedConnectionFactory:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn

    def __call__(self):
        return _ScopedSession(self._dsn)


class _ConfigStore(ConfigStore):
    """Keep quality-worker config reads off the database."""

    def __init__(self) -> None:
        self.config = {
            "ingest": {"optical": {"auto_after_quality": False}},
            "quality": {"enabled_optional_rules": []},
        }

    def get_config_record(self) -> dict:
        return {"config": self.config, "updated_at": None}


def _install_schema(scoped_dsn: str, schema: str) -> None:
    with psycopg.connect(scoped_dsn, connect_timeout=10) as connection:
        assert connection.execute("SELECT current_schema()").fetchone()[0] == schema
        connection.execute(
            """
            CREATE TABLE partition_batches (
              batch_id TEXT PRIMARY KEY,
              batch_name TEXT NOT NULL,
              data_type TEXT NOT NULL,
              source_schema JSONB NOT NULL DEFAULT '{}'::jsonb,
              normalized_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
              status TEXT NOT NULL DEFAULT 'pending',
              created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
              updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE partition_job_attempts (
              task_id TEXT PRIMARY KEY,
              batch_id TEXT NOT NULL REFERENCES partition_batches(batch_id) ON DELETE CASCADE,
              asset_ids TEXT[] NOT NULL DEFAULT '{}',
              operation TEXT NOT NULL,
              status TEXT NOT NULL,
              attempt_no INT NOT NULL,
              payload JSONB NOT NULL DEFAULT '{}'::jsonb,
              created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
              updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        connection.commit()
        apply_schema(connection, commit=True)
        apply_scene_domain_schema(connection, commit=True)


@pytest.fixture
def real_database(monkeypatch):
    raw_dsn = os.getenv("CUBE_WEB_POSTGRES_DSN", "").strip()
    if not raw_dsn:
        pytest.fail("real quality/partition regression tests require CUBE_WEB_POSTGRES_DSN")
    with psycopg.connect(raw_dsn, connect_timeout=5) as connection:
        assert connection.execute("SELECT 1").fetchone() == (1,)

    schema = f"qpfin_{uuid4().hex[:12]}"
    scoped_dsn = make_conninfo(raw_dsn, options=f"-c search_path={schema}")
    admin = psycopg.connect(raw_dsn, autocommit=True, connect_timeout=10)
    try:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        _install_schema(scoped_dsn, schema)
        factory = _ScopedConnectionFactory(scoped_dsn)
        store = OpenGaussPartitionDomainStore(connection_factory=factory)
        repository = OpenGaussSceneRepository(None, connection_factory=factory)
        previous_store = get_partition_domain_store()
        monkeypatch.setattr(config_store, "_store", _ConfigStore())
        set_partition_domain_store(store)
        try:
            yield SimpleNamespace(
                schema=schema,
                scoped_dsn=scoped_dsn,
                factory=factory,
                store=store,
                repository=repository,
            )
        finally:
            set_partition_domain_store(previous_store)
    finally:
        try:
            admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        finally:
            admin.close()


def _seed_partition_case(
    database,
    *,
    tag: str,
    versions: int = 1,
    current_version_index: int = 0,
    unit_status: str = "running",
    unit_quality_status: str = "pending",
    unit_output_version_index: int | None = None,
) -> dict:
    token = uuid4().hex[:12]
    output_versions = tuple(f"qpfin-version-{tag}-{index}-{token}" for index in range(versions))
    current_version = output_versions[current_version_index]
    dataset_id = f"qpfin-dataset-{tag}-{token}"
    batch_id = f"qpfin-batch-{tag}-{token}"
    task_id = f"qpfin-task-{tag}-{token}"
    partition_run_id = f"qpfin-run-{tag}-{token}"
    scene_id = f"qpfin-scene-{tag}-{token}"
    asset_id = f"qpfin-asset-{tag}-{token}"
    load_batch_id = f"qpfin-load-{tag}-{token}"
    band_unit_ids = (
        f"qpfin-band-{tag}-a-{token}",
        f"qpfin-band-{tag}-b-{token}",
    )
    source_uri = f"s3://cube/qpfin/{tag}/{token}/source.tif"
    unit_output_version = (
        None if unit_output_version_index is None else output_versions[unit_output_version_index]
    )

    with psycopg.connect(database.scoped_dsn, connect_timeout=10) as connection:
        connection.execute(
            "INSERT INTO partition_batches "
            "(batch_id, batch_name, data_type, source_schema, normalized_payload, status) "
            "VALUES (%s, %s, 'optical', '{}'::jsonb, '{}'::jsonb, 'running')",
            (batch_id, batch_id),
        )
        connection.execute(
            "INSERT INTO partition_job_attempts "
            "(task_id, batch_id, operation, status, attempt_no, payload) "
            "VALUES (%s, %s, 'run', 'running', 1, '{}'::jsonb)",
            (task_id, batch_id),
        )
        for version in output_versions:
            connection.execute(
                "INSERT INTO partition_output_versions "
                "(dataset_id, output_version, task_id, grid_type, requested_grid_level, "
                "requested_grid_level_name, partition_method, status, object_prefix, completed_at) "
                "VALUES (%s, %s, %s, 'geohash', 5, 'Geohash precision 5', 'logical', 'completed', %s, now())",
                (dataset_id, version, task_id, f"partition/{dataset_id}/versions/{version}/"),
            )
        connection.execute(
            "INSERT INTO partition_datasets "
            "(dataset_id, batch_id, dataset_code, dataset_title, data_type, attributes, grid_type, "
            "requested_grid_level, requested_grid_level_name, partition_method, cover_mode, "
            "partition_status, partition_completed_at, current_output_version, quality_status, quality_sequence) "
            "VALUES (%s, %s, %s, %s, 'optical', '{}'::jsonb, 'geohash', 5, 'Geohash precision 5', "
            "'logical', 'intersect', 'completed', now(), %s, 'pending', 0)",
            (dataset_id, batch_id, dataset_id, dataset_id, current_version),
        )
        connection.execute(
            "INSERT INTO datasets (dataset_id, dataset_code, dataset_title, data_type, status, auto_ingest_allowed) "
            "VALUES (%s, %s, %s, 'optical', 'active', TRUE)",
            (dataset_id, dataset_id, dataset_id),
        )
        connection.execute(
            "INSERT INTO scenes (scene_id, dataset_id, scene_key, identity_key, source_uri, status) "
            "VALUES (%s, %s, %s, %s, %s, 'loaded')",
            (scene_id, dataset_id, scene_id, scene_id, source_uri),
        )
        connection.execute(
            "INSERT INTO scene_assets (scene_id, asset_id, source_uri) VALUES (%s, %s, %s)",
            (scene_id, asset_id, source_uri),
        )
        for index, band_unit_id in enumerate(band_unit_ids):
            connection.execute(
                "INSERT INTO scene_bands "
                "(scene_id, asset_id, band_unit_id, band_code, band_type, display_order) "
                "VALUES (%s, %s, %s, %s, 'spectral', %s)",
                (scene_id, asset_id, band_unit_id, f"B{index + 1}", index),
            )
        connection.execute(
            "INSERT INTO load_batches (load_batch_id, batch_name, status) VALUES (%s, %s, 'succeeded')",
            (load_batch_id, load_batch_id),
        )
        connection.execute(
            "INSERT INTO load_batch_scenes "
            "(load_batch_id, scene_id, source_asset_id, source_uri, load_status) "
            "VALUES (%s, %s, %s, %s, 'succeeded')",
            (load_batch_id, scene_id, asset_id, source_uri),
        )
        connection.execute(
            "INSERT INTO partition_runs "
            "(partition_run_id, status, attributes, merge_key, merge_state, submission_count) "
            "VALUES (%s, 'running', %s::jsonb, %s, 'open', 1)",
            (partition_run_id, json.dumps({"task_id": task_id}), f"merge-{partition_run_id}"),
        )
        grid_config = json.dumps({
            "grid_type": "geohash",
            "requested_grid_level": 5,
            "band_unit_ids": list(band_unit_ids),
        })
        connection.execute(
            "INSERT INTO partition_run_scenes "
            "(partition_run_id, selection_id, scene_id, dataset_id, status, grid_config, "
            "output_version, idempotency_key, attempt_count) "
            "VALUES (%s, %s, %s, %s, 'running', %s::jsonb, NULL, %s, 0)",
            (
                partition_run_id,
                f"selection-{token}",
                scene_id,
                dataset_id,
                grid_config,
                f"idempotency-{token}",
            ),
        )
        for band_unit_id in band_unit_ids:
            connection.execute(
                "INSERT INTO partition_data_unit_grid_status "
                "(dataset_id, scene_id, band_unit_id, grid_type, grid_level, partition_run_id, "
                "partition_status, quality_status, ingest_status, output_version, attempt_no) "
                "VALUES (%s, %s, %s, 'geohash', 5, %s, %s, %s, 'pending', %s, 0)",
                (
                    dataset_id,
                    scene_id,
                    band_unit_id,
                    partition_run_id,
                    unit_status,
                    unit_quality_status,
                    unit_output_version,
                ),
            )
        connection.commit()

    return {
        "token": token,
        "dataset_id": dataset_id,
        "batch_id": batch_id,
        "task_id": task_id,
        "partition_run_id": partition_run_id,
        "scene_id": scene_id,
        "band_unit_ids": band_unit_ids,
        "output_versions": output_versions,
        "current_version": current_version,
    }


def _complete_quality_run(database, monkeypatch, ids: dict, *, output_version: str | None = None) -> str:
    version = output_version or ids["current_version"]
    run_id = uuid4()
    snapshot = RuleSnapshot(
        code=_RULE_CODE,
        name="Real database no-op rule",
        description="",
        applicability={"data_types": ["optical"]},
        mandatory=True,
        parameters={},
        implementation_version=_RULE_VERSION,
    )
    with database.store.transaction() as tx:
        allocate_quality_run(
            tx,
            dataset_id=ids["dataset_id"],
            output_version=version,
            expected_current_output_version=version,
            quality_run_id=run_id,
            trigger_event_id=uuid4(),
            trigger="automatic",
            requested_by="qpfin-real-db",
            rule_set_version="qpfin-v1",
            rule_snapshot=(snapshot,),
        )
    with database.store.transaction() as tx:
        leases = claim_quality_runs(tx, worker_id="qpfin-real-db-worker", limit=10)
    matched = [lease for lease in leases if lease.quality_run_id == run_id]
    assert len(matched) == 1

    registry = RuleRegistry((
        RegisteredRule(
            code=snapshot.code,
            name=snapshot.name,
            applicability=dict(snapshot.applicability),
            mandatory=snapshot.mandatory,
            parameters=dict(snapshot.parameters),
            implementation_version=snapshot.implementation_version,
            evaluator=lambda _context: (),
        ),
    ))
    monkeypatch.setattr(quality_worker, "default_rule_registry", lambda: registry)
    monkeypatch.setattr(quality_worker, "quality_object_reader", lambda: object())
    execute_quality_run(matched[0])
    return str(run_id)


def _partition_dataset_state(database, dataset_id: str) -> dict:
    with psycopg.connect(database.scoped_dsn, row_factory=dict_row) as connection:
        row = connection.execute(
            "SELECT current_output_version, current_quality_run_id, quality_status, quality_sequence "
            "FROM partition_datasets WHERE dataset_id = %s",
            (dataset_id,),
        ).fetchone()
    assert row is not None
    return row


def _grid_rows(database, ids: dict) -> list[dict]:
    with psycopg.connect(database.scoped_dsn, row_factory=dict_row) as connection:
        return connection.execute(
            "SELECT band_unit_id, partition_status, quality_status, output_version, "
            "error_message, ingest_status "
            "FROM partition_data_unit_grid_status WHERE partition_run_id = %s ORDER BY band_unit_id",
            (ids["partition_run_id"],),
        ).fetchall()


def _finalize_partition(database, ids: dict, *, output_version: str | None = None) -> str | None:
    result = {
        "status": "completed",
        "datasets": [{
            "dataset_id": ids["dataset_id"],
            "status": "completed",
            "output_version": output_version or ids["current_version"],
            "scenes": [{"scene_id": ids["scene_id"], "status": "completed"}],
        }],
    }
    return database.repository.update_partition_task(ids["task_id"], "completed", result)


def test_quality_finished_before_finalization_projects_quality_and_unlocks_manual_ingest(
    real_database, monkeypatch,
) -> None:
    ids = _seed_partition_case(real_database, tag="quality-first")
    run_id = _complete_quality_run(real_database, monkeypatch, ids)

    state = _partition_dataset_state(real_database, ids["dataset_id"])
    assert state["quality_status"] == "pass"
    assert str(state["current_quality_run_id"]) == run_id
    assert state["current_output_version"] == ids["current_version"]
    rows = _grid_rows(real_database, ids)
    assert len(rows) == len(ids["band_unit_ids"]) == 2
    assert {row["partition_status"] for row in rows} == {"running"}
    assert {row["quality_status"] for row in rows} == {"pending"}
    with psycopg.connect(real_database.scoped_dsn) as connection:
        assert connection.execute(
            "SELECT count(*) FROM ingest_runs WHERE dataset_id = %s", (ids["dataset_id"],)
        ).fetchone()[0] == 0

    assert _finalize_partition(real_database, ids) == ids["partition_run_id"]

    rows = _grid_rows(real_database, ids)
    assert {row["partition_status"] for row in rows} == {"completed"}
    assert {row["output_version"] for row in rows} == {ids["current_version"]}
    assert {row["quality_status"] for row in rows} == {"pass"}
    assert {row["error_message"] for row in rows} == {None}

    created = request_manual_ingest(ids["dataset_id"], requested_by="qpfin-real-db")
    assert created["output_version"] == ids["current_version"]
    assert created["created"] == len(ids["band_unit_ids"])
    with psycopg.connect(real_database.scoped_dsn, row_factory=dict_row) as connection:
        scenes = connection.execute(
            "SELECT s.output_version, s.band_unit_ids, s.provenance "
            "FROM ingest_run_scenes s JOIN ingest_runs i ON i.ingest_run_id = s.ingest_run_id "
            "WHERE i.dataset_id = %s ORDER BY s.idempotency_key",
            (ids["dataset_id"],),
        ).fetchall()
    assert len(scenes) == len(ids["band_unit_ids"])
    assert {scene["output_version"] for scene in scenes} == {ids["current_version"]}
    assert {item for scene in scenes for item in scene["band_unit_ids"]} == set(ids["band_unit_ids"])
    assert {scene["provenance"]["quality_run_id"] for scene in scenes} == {run_id}


def test_finalization_before_quality_then_quality_pass_projects_completed_units(
    real_database, monkeypatch,
) -> None:
    ids = _seed_partition_case(real_database, tag="partition-first")

    assert _finalize_partition(real_database, ids) == ids["partition_run_id"]
    rows = _grid_rows(real_database, ids)
    assert {row["partition_status"] for row in rows} == {"completed"}
    assert {row["output_version"] for row in rows} == {ids["current_version"]}
    assert {row["quality_status"] for row in rows} == {"pending"}
    assert _partition_dataset_state(real_database, ids["dataset_id"])["quality_status"] == "pending"

    run_id = _complete_quality_run(real_database, monkeypatch, ids)

    state = _partition_dataset_state(real_database, ids["dataset_id"])
    assert state["quality_status"] == "pass"
    assert str(state["current_quality_run_id"]) == run_id
    rows = _grid_rows(real_database, ids)
    assert {row["partition_status"] for row in rows} == {"completed"}
    assert {row["output_version"] for row in rows} == {ids["current_version"]}
    assert {row["quality_status"] for row in rows} == {"pass"}
    assert {row["error_message"] for row in rows} == {None}


def test_old_version_finalization_does_not_inherit_current_version_quality(real_database) -> None:
    ids = _seed_partition_case(
        real_database,
        tag="old-version",
        versions=2,
        current_version_index=1,
    )
    old_version, current_version = ids["output_versions"]
    quality_run_id = uuid4()
    with psycopg.connect(real_database.scoped_dsn) as connection:
        connection.execute(
            "INSERT INTO partition_quality_runs "
            "(quality_run_id, dataset_id, output_version, quality_sequence, trigger, requested_by, "
            "rule_set_version, rule_snapshot, status, result_complete, completed_at) "
            "VALUES (%s, %s, %s, 1, 'automatic', 'qpfin-real-db', 'qpfin-v1', '[]'::jsonb, 'pass', TRUE, now())",
            (quality_run_id, ids["dataset_id"], current_version),
        )
        connection.execute(
            "UPDATE partition_datasets SET current_output_version = %s, "
            "current_quality_run_id = %s, quality_status = 'pass' WHERE dataset_id = %s",
            (current_version, quality_run_id, ids["dataset_id"]),
        )
        connection.commit()

    assert _finalize_partition(real_database, ids, output_version=old_version) == ids["partition_run_id"]

    rows = _grid_rows(real_database, ids)
    assert {row["partition_status"] for row in rows} == {"completed"}
    assert {row["output_version"] for row in rows} == {old_version}
    assert {row["quality_status"] for row in rows} == {"pending"}
    assert {row["error_message"] for row in rows} == {None}
    state = _partition_dataset_state(real_database, ids["dataset_id"])
    assert state["current_output_version"] == current_version
    assert state["quality_status"] == "pass"


def test_new_version_finalization_does_not_inherit_old_unit_quality(real_database) -> None:
    ids = _seed_partition_case(
        real_database,
        tag="new-version",
        versions=2,
        current_version_index=1,
        unit_quality_status="pass",
        unit_output_version_index=0,
    )
    old_version, current_version = ids["output_versions"]
    assert old_version != current_version

    assert _finalize_partition(real_database, ids, output_version=current_version) == ids["partition_run_id"]

    rows = _grid_rows(real_database, ids)
    assert {row["partition_status"] for row in rows} == {"completed"}
    assert {row["output_version"] for row in rows} == {current_version}
    assert {row["quality_status"] for row in rows} == {"pending"}
    state = _partition_dataset_state(real_database, ids["dataset_id"])
    assert state["current_output_version"] == current_version
    assert state["current_quality_run_id"] is None
    assert state["quality_status"] == "pending"
