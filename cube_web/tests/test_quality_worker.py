import json
from threading import Event, Lock, Thread
from types import SimpleNamespace
from uuid import uuid4

import pytest

from cube_web.services.config_store import default_config
from cube_web.services.quality_repository import QualityLease, StaleQualityLease, quality_lease_from_transaction
from cube_web.services.quality_rules import QualityFinding
from cube_web.services.quality_worker import QualityRuntime, _errors_from_findings, _safe_execution_error, execute_quality_run


def test_safe_execution_error_keeps_actionable_reason_without_credentials_or_object_uris() -> None:
    error = OSError("s3://access:secret@minio/private.tif")

    persisted = _safe_execution_error(error, "quality rule execution failed")

    assert persisted == "quality rule execution failed (OSError: [object URI redacted])"
    assert "secret" not in persisted
    assert "s3://" not in persisted


def test_safe_execution_error_includes_the_underlying_cause() -> None:
    try:
        try:
            raise OSError("source object could not be opened")
        except OSError as cause:
            raise RuntimeError("quality rule failed: asset_readability") from cause
    except RuntimeError as error:
        persisted = _safe_execution_error(error, "quality run execution failed")

    assert "quality rule failed: asset_readability" in persisted
    assert "caused by OSError: source object could not be opened" in persisted


def test_auto_ingest_after_quality_is_disabled_by_default() -> None:
    assert default_config()["ingest"]["optical"]["auto_after_quality"] is False


def test_worker_preserves_all_finding_identity_fields_when_persisting_errors() -> None:
    run_id = uuid4()
    finding = QualityFinding(
        error_code="invalid_bbox",
        message="bounds are invalid",
        source_asset_id="asset-1",
        tile_id="tile-1",
        index_id="index-1",
        output_id="output-1",
        row_number=7,
        field="bbox",
        context={"west": 181},
    )

    (error,) = _errors_from_findings(run_id, "cell_bbox_validity", (finding,))

    assert error.quality_run_id == run_id
    assert error.rule_code == "cell_bbox_validity"
    assert error.error_code == "invalid_bbox"
    assert error.source_asset_id == "asset-1"
    assert error.tile_id == "tile-1"
    assert error.index_id == "index-1"
    assert error.output_id == "output-1"
    assert error.row_number == 7
    assert error.field == "bbox"
    assert error.context == {"west": 181}


class _QualityTransaction:
    def cursor(self, **_kwargs):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, _sql, _params=None) -> None:
        return None

    def fetchone(self):
        return {"data_type": "optical", "product_type": None}


class _QualityStore:
    def __init__(self, tx: _QualityTransaction) -> None:
        self.tx = tx

    def transaction(self):
        return self.tx


def test_current_quality_completion_enqueues_auto_ingest_only_when_enabled(monkeypatch) -> None:
    tx = _QualityTransaction()
    lease = QualityLease(uuid4(), "quality-worker", 1)
    snapshot = SimpleNamespace(code="rule", implementation_version="v1", mandatory=True)
    run = SimpleNamespace(dataset_id="dataset-a", output_version="output-v1", rule_snapshot=(snapshot,))
    rule = SimpleNamespace(implementation_version="v1", evaluate=lambda _context: ())
    created: list[dict] = []

    monkeypatch.setattr("cube_web.services.quality_worker.require_open_gauss_domain_store", lambda: _QualityStore(tx))
    monkeypatch.setattr("cube_web.services.quality_worker.start_quality_run", lambda *_args, **_kwargs: run)
    monkeypatch.setattr("cube_web.services.quality_worker.default_rule_registry", lambda: SimpleNamespace(get=lambda _code: rule))
    monkeypatch.setattr("cube_web.services.quality_worker.quality_object_reader", lambda: object())
    monkeypatch.setattr("cube_web.services.quality_worker._write_findings", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("cube_web.services.quality_worker.finish_quality_result", lambda _tx, *, result: result)
    monkeypatch.setattr("cube_web.services.quality_worker.assert_quality_result_totals", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("cube_web.services.quality_worker.reduce_quality_status", lambda *_args: "pass")
    monkeypatch.setattr("cube_web.services.quality_worker.complete_quality_run_if_current", lambda *_args, **_kwargs: True)
    monkeypatch.setattr("cube_web.services.quality_worker.auto_ingest_after_quality_enabled", lambda: True)
    monkeypatch.setattr(
        "cube_web.services.quality_worker.create_ingest_runs_after_quality",
        lambda _tx, **kwargs: created.append(kwargs) or 1,
    )

    execute_quality_run(lease)

    assert created == [{
        "quality_run_id": lease.quality_run_id,
        "dataset_id": "dataset-a",
        "output_version": "output-v1",
        "quality_status": "pass",
    }]


def test_current_quality_completion_does_not_enqueue_ingest_by_default(monkeypatch) -> None:
    tx = _QualityTransaction()
    lease = QualityLease(uuid4(), "quality-worker", 1)
    snapshot = SimpleNamespace(code="rule", implementation_version="v1", mandatory=True)
    run = SimpleNamespace(dataset_id="dataset-a", output_version="output-v1", rule_snapshot=(snapshot,))
    rule = SimpleNamespace(implementation_version="v1", evaluate=lambda _context: ())

    monkeypatch.setattr("cube_web.services.quality_worker.require_open_gauss_domain_store", lambda: _QualityStore(tx))
    monkeypatch.setattr("cube_web.services.quality_worker.start_quality_run", lambda *_args, **_kwargs: run)
    monkeypatch.setattr("cube_web.services.quality_worker.default_rule_registry", lambda: SimpleNamespace(get=lambda _code: rule))
    monkeypatch.setattr("cube_web.services.quality_worker.quality_object_reader", lambda: object())
    monkeypatch.setattr("cube_web.services.quality_worker._write_findings", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("cube_web.services.quality_worker.finish_quality_result", lambda _tx, *, result: result)
    monkeypatch.setattr("cube_web.services.quality_worker.assert_quality_result_totals", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("cube_web.services.quality_worker.reduce_quality_status", lambda *_args: "pass")
    monkeypatch.setattr("cube_web.services.quality_worker.complete_quality_run_if_current", lambda *_args, **_kwargs: True)
    monkeypatch.setattr("cube_web.services.quality_worker.auto_ingest_after_quality_enabled", lambda: False)
    monkeypatch.setattr(
        "cube_web.services.quality_worker.create_ingest_runs_after_quality",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("quality completion queued ingest")),
    )

    execute_quality_run(lease)


def test_stale_quality_completion_does_not_enqueue_auto_ingest(monkeypatch) -> None:
    tx = _QualityTransaction()
    statements = []
    monkeypatch.setattr(tx, "execute", lambda sql, _params=None: statements.append(sql))
    lease = QualityLease(uuid4(), "quality-worker", 1)
    snapshot = SimpleNamespace(code="rule", implementation_version="v1", mandatory=True)
    run = SimpleNamespace(dataset_id="dataset-a", output_version="output-v1", rule_snapshot=(snapshot,))
    rule = SimpleNamespace(implementation_version="v1", evaluate=lambda _context: ())

    monkeypatch.setattr("cube_web.services.quality_worker.require_open_gauss_domain_store", lambda: _QualityStore(tx))
    monkeypatch.setattr("cube_web.services.quality_worker.start_quality_run", lambda *_args, **_kwargs: run)
    monkeypatch.setattr("cube_web.services.quality_worker.default_rule_registry", lambda: SimpleNamespace(get=lambda _code: rule))
    monkeypatch.setattr("cube_web.services.quality_worker.quality_object_reader", lambda: object())
    monkeypatch.setattr("cube_web.services.quality_worker._write_findings", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("cube_web.services.quality_worker.finish_quality_result", lambda _tx, *, result: result)
    monkeypatch.setattr("cube_web.services.quality_worker.assert_quality_result_totals", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("cube_web.services.quality_worker.reduce_quality_status", lambda *_args: "pass")
    monkeypatch.setattr("cube_web.services.quality_worker.complete_quality_run_if_current", lambda *_args, **_kwargs: False)
    monkeypatch.setattr("cube_web.services.quality_worker.auto_ingest_after_quality_enabled", lambda: True)
    monkeypatch.setattr(
        "cube_web.services.quality_worker.create_ingest_runs_after_quality",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("stale run queued ingest")),
    )

    execute_quality_run(lease)
    assert not any("UPDATE partition_data_unit_grid_status" in sql for sql in statements)


def test_download_wait_metrics_are_incremental_per_rule_including_error_path(monkeypatch) -> None:
    from cube_web.services import quality_worker as worker
    from cube_web.services.quality_object_reader import QualityObjectReader

    class InstrumentedReader(QualityObjectReader):
        def __init__(self) -> None:
            self.wait = 0.0

        def download_wait_seconds(self) -> float:
            return self.wait

    reader = InstrumentedReader()
    tx = _QualityTransaction()
    lease = QualityLease(uuid4(), "quality-worker", 1)
    snapshots = (
        SimpleNamespace(code="first", implementation_version="v1", mandatory=True),
        SimpleNamespace(code="second", implementation_version="v1", mandatory=True),
    )
    run = SimpleNamespace(dataset_id="dataset-a", output_version="output-v1", rule_snapshot=snapshots)

    def first(_context):
        reader.wait += 0.25
        return ()

    def second(_context):
        reader.wait += 0.5
        raise ValueError("broken rule")

    rules = {
        "first": SimpleNamespace(implementation_version="v1", evaluate=first),
        "second": SimpleNamespace(implementation_version="v1", evaluate=second),
    }
    completed = []
    finalized = []

    monkeypatch.setattr(worker, "require_open_gauss_domain_store", lambda: _QualityStore(tx))
    monkeypatch.setattr(worker, "start_quality_run", lambda *_args, **_kwargs: run)
    monkeypatch.setattr(worker, "default_rule_registry", lambda: SimpleNamespace(get=rules.get))
    monkeypatch.setattr(worker, "quality_object_reader", lambda: reader)
    monkeypatch.setattr(worker, "_write_findings", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "finish_quality_result", lambda _tx, *, result: completed.append(result) or result)
    monkeypatch.setattr(worker, "_finalize_failed_quality_run", lambda _store, **kwargs: finalized.append(kwargs))

    execute_quality_run(lease)

    assert [result.metrics for result in completed] == [
        {"download_wait_sec": 0.25},
        {"download_wait_sec": 0.5},
    ]
    assert completed[1].status == "error"
    assert finalized and len(finalized[0]["results"]) == 2


def test_fake_reader_and_prefetched_readability_leave_download_wait_metrics_empty(monkeypatch) -> None:
    from cube_web.services import quality_worker as worker
    from cube_web.services.quality_object_reader import QualityObjectReader

    class InstrumentedReader(QualityObjectReader):
        def __init__(self) -> None:
            self.wait = 0.0

        def download_wait_seconds(self) -> float:
            return self.wait

        def inspect(self, *_args, **_kwargs):
            return None

    class ReadabilityTransaction(_QualityTransaction):
        def fetchall(self):
            return [{
                "dataset_id": "dataset",
                "output_version": "v1",
                "source_asset_id": "asset-1",
                "checksum": "before",
            }]

    tx = _QualityTransaction()
    lease = QualityLease(uuid4(), "quality-worker", 1)
    snapshot = SimpleNamespace(code="rule", implementation_version="v1", mandatory=True)
    run = SimpleNamespace(dataset_id="dataset-a", output_version="output-v1", rule_snapshot=(snapshot,))
    rule = SimpleNamespace(implementation_version="v1", evaluate=lambda _context: ())
    completed = []

    monkeypatch.setattr(worker, "require_open_gauss_domain_store", lambda: _QualityStore(tx))
    monkeypatch.setattr(worker, "start_quality_run", lambda *_args, **_kwargs: run)
    monkeypatch.setattr(worker, "default_rule_registry", lambda: SimpleNamespace(get=lambda _code: rule))
    monkeypatch.setattr(worker, "quality_object_reader", lambda: SimpleNamespace(inspect=lambda *_a, **_kw: None))
    monkeypatch.setattr(worker, "_write_findings", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "finish_quality_result", lambda _tx, *, result: completed.append(result) or result)
    monkeypatch.setattr(worker, "assert_quality_result_totals", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "reduce_quality_status", lambda *_args: "pass")
    monkeypatch.setattr(worker, "complete_quality_run_if_current", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(worker, "auto_ingest_after_quality_enabled", lambda: False)

    execute_quality_run(lease)
    assert completed[-1].metrics == {}

    completed.clear()
    readability_tx = ReadabilityTransaction()
    readability_snapshot = SimpleNamespace(code="asset_readability", implementation_version="1.0.0", mandatory=True)
    readability_run = SimpleNamespace(
        dataset_id="dataset", output_version="v1", rule_snapshot=(readability_snapshot,),
    )
    readability_rule = SimpleNamespace(
        implementation_version="1.0.0", evaluate=lambda _context: pytest.fail("must use prefetched findings"),
    )
    monkeypatch.setattr(worker, "require_open_gauss_domain_store", lambda: _QualityStore(readability_tx))
    monkeypatch.setattr(worker, "start_quality_run", lambda *_args, **_kwargs: readability_run)
    monkeypatch.setattr(worker, "default_rule_registry", lambda: SimpleNamespace(get=lambda _code: readability_rule))
    monkeypatch.setattr(worker, "quality_object_reader", lambda: InstrumentedReader())
    monkeypatch.setattr(worker, "heartbeat_quality_run", lambda *_args, **_kwargs: True)

    execute_quality_run(
        lease,
        readability_executor=lambda _request, _pulse: (),
    )
    assert completed[-1].metrics == {}


def test_execution_transaction_reestablishes_the_quality_lease(monkeypatch) -> None:
    """Execution must carry its own lease marker instead of relying on the
    pooled connection that committed the running transition."""
    tx = _QualityTransaction()
    lease = QualityLease(uuid4(), "quality-worker", 1)
    snapshot = SimpleNamespace(code="rule", implementation_version="v1", mandatory=True)
    run = SimpleNamespace(dataset_id="dataset-a", output_version="output-v1", rule_snapshot=(snapshot,))
    rule = SimpleNamespace(implementation_version="v1", evaluate=lambda _context: ())
    markers = []

    def record_lease(tx_arg, *, result):
        markers.append(quality_lease_from_transaction(tx_arg, result.quality_run_id))
        return result

    monkeypatch.setattr("cube_web.services.quality_worker.require_open_gauss_domain_store", lambda: _QualityStore(tx))
    monkeypatch.setattr("cube_web.services.quality_worker.start_quality_run", lambda *_args, **_kwargs: run)
    monkeypatch.setattr("cube_web.services.quality_worker.default_rule_registry", lambda: SimpleNamespace(get=lambda _code: rule))
    monkeypatch.setattr("cube_web.services.quality_worker.quality_object_reader", lambda: object())
    monkeypatch.setattr("cube_web.services.quality_worker._write_findings", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("cube_web.services.quality_worker.finish_quality_result", record_lease)
    monkeypatch.setattr("cube_web.services.quality_worker.assert_quality_result_totals", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("cube_web.services.quality_worker.reduce_quality_status", lambda *_args: "pass")
    monkeypatch.setattr("cube_web.services.quality_worker.complete_quality_run_if_current", lambda *_args, **_kwargs: True)
    monkeypatch.setattr("cube_web.services.quality_worker.auto_ingest_after_quality_enabled", lambda: False)

    execute_quality_run(lease)

    assert markers == [lease]


def test_runtime_continues_after_a_stale_lease(monkeypatch) -> None:
    runtime = QualityRuntime()
    first = QualityLease(uuid4(), "quality-worker", 1)
    second = QualityLease(uuid4(), "quality-worker", 1)
    seen = []

    def execute(lease):
        seen.append(lease.quality_run_id)
        if lease == first:
            raise StaleQualityLease(str(lease.quality_run_id))

    monkeypatch.setattr("cube_web.services.quality_worker.execute_quality_run", execute)

    runtime._execute_claimed_runs([first, second])

    assert seen == [first.quality_run_id, second.quality_run_id]


def test_runtime_continues_after_an_unexpected_run_error(monkeypatch) -> None:
    runtime = QualityRuntime()
    first = QualityLease(uuid4(), "quality-worker", 1)
    second = QualityLease(uuid4(), "quality-worker", 1)
    seen = []

    def execute(lease):
        seen.append(lease.quality_run_id)
        if lease == first:
            raise RuntimeError("unexpected rule worker failure")

    monkeypatch.setattr("cube_web.services.quality_worker.execute_quality_run", execute)

    runtime._execute_claimed_runs([first, second])

    assert seen == [first.quality_run_id, second.quality_run_id]


def test_runtime_executes_independent_leases_with_bounded_parallelism(monkeypatch) -> None:
    runtime = QualityRuntime(execution_workers=2)
    leases = [QualityLease(uuid4(), "quality-worker", 1) for _ in range(3)]
    first_batch_started = Event()
    release_first_batch = Event()
    lock = Lock()
    active = 0
    peak = 0
    seen = []

    def execute(lease):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
            seen.append(lease.quality_run_id)
            if len(seen) == 2:
                first_batch_started.set()
        if len(seen) <= 2:
            assert release_first_batch.wait(timeout=1)
        with lock:
            active -= 1

    monkeypatch.setattr("cube_web.services.quality_worker.execute_quality_run", execute)
    thread = Thread(target=runtime._execute_claimed_runs, args=(leases,))
    thread.start()
    assert first_batch_started.wait(timeout=1)
    release_first_batch.set()
    thread.join(timeout=1)

    assert not thread.is_alive()
    assert peak == 2
    assert set(seen) == {lease.quality_run_id for lease in leases}


def test_claimed_run_logs_with_quality_run_context(monkeypatch, caplog) -> None:
    import logging

    from cube_split.logging_config import configure_logging

    configure_logging(service="cube-web")
    runtime = QualityRuntime(execution_workers=1)
    lease = QualityLease(uuid4(), "quality-worker", 1)
    monkeypatch.setattr("cube_web.services.quality_worker.execute_quality_run", lambda claimed: None)

    with caplog.at_level(logging.INFO, logger="cube_web.services.quality_worker"):
        runtime._execute_claimed_runs([lease])

    record = next(record for record in caplog.records if record.getMessage() == "quality.run_started")
    assert record.cube_context["quality_run_id"] == str(lease.quality_run_id)
    assert record.cube_context["worker_id"] == "quality-worker"


def test_readability_uses_remote_result_outside_transaction_and_checks_lease_at_write(monkeypatch):
    from cube_web.services import quality_worker as worker

    active = [0]

    class Tracked(_QualityTransaction):
        def __enter__(self):
            active[0] += 1
            return self

        def __exit__(self, *_args):
            active[0] -= 1

        def fetchall(self):
            return [{"dataset_id": "dataset", "output_version": "v1", "source_asset_id": "asset-1",
                     "checksum": getattr(self, "checksum", "before")}]

    tx = Tracked()
    lease = QualityLease(uuid4(), "owner", 1)
    snapshot = SimpleNamespace(code="asset_readability", implementation_version="1.0.0", mandatory=True)
    run = SimpleNamespace(dataset_id="dataset", output_version="v1", rule_snapshot=(snapshot,))
    findings = (worker.QualityFinding("unreadable", "unreadable", source_asset_id="asset-1"),)
    calls = []

    def executor(request, pulse):
        assert active[0] == 0
        assert pulse()
        assert request.output_version == "v1" and request.rows[0]["source_asset_id"] == "asset-1"
        calls.append("computed")
        return findings

    def heartbeat(*_args, **_kwargs):
        assert active[0] > 0
        calls.append("lease")
        return True

    def persist(*_args, **kwargs):
        assert active[0] > 0
        assert kwargs["findings"] == findings
        calls.append("persisted")

    rule = SimpleNamespace(implementation_version="1.0.0", evaluate=lambda _ctx: pytest.fail("must use prefetched findings"))
    monkeypatch.setattr(worker, "require_open_gauss_domain_store", lambda: _QualityStore(tx))
    monkeypatch.setattr(worker, "start_quality_run", lambda *_a, **_kw: run)
    monkeypatch.setattr(worker, "default_rule_registry", lambda: SimpleNamespace(get=lambda _code: rule))
    monkeypatch.setattr(worker, "heartbeat_quality_run", heartbeat)
    monkeypatch.setattr(worker, "quality_object_reader", object)
    monkeypatch.setattr(worker, "_write_findings", persist)
    monkeypatch.setattr(worker, "finish_quality_result", lambda _tx, *, result: result)
    monkeypatch.setattr(worker, "assert_quality_result_totals", lambda *_a, **_kw: None)
    monkeypatch.setattr(worker, "complete_quality_run_if_current", lambda *_a, **_kw: True)
    monkeypatch.setattr(worker, "auto_ingest_after_quality_enabled", lambda: False)
    worker.execute_quality_run(lease, readability_executor=executor)
    assert calls == ["lease", "computed", "lease", "persisted"]

    calls.clear()
    heartbeats = iter([True, False])
    monkeypatch.setattr(worker, "heartbeat_quality_run", lambda *_a, **_kw: next(heartbeats))
    with pytest.raises(worker.StaleQualityLease, match="before writing"):
        worker.execute_quality_run(lease, readability_executor=executor)
    assert calls == ["computed"]

    calls.clear()
    monkeypatch.setattr(worker, "heartbeat_quality_run", heartbeat)
    monkeypatch.setattr(worker, "_finalize_failed_quality_run",
                        lambda _store, **kw: calls.append(str(kw["exc"])))

    def changed_during_remote(request, pulse):
        output = executor(request, pulse)
        tx.checksum = "after"
        return output

    worker.execute_quality_run(lease, readability_executor=changed_during_remote)
    assert calls == ["lease", "computed", "lease", "quality asset snapshot changed while Worker computation was in flight"]


class _CarbonWorkerCursor:
    def __init__(self, tx: "_CarbonWorkerTx") -> None:
        self.tx = tx
        self.rows: list[dict[str, object]] = []
        self.one: dict[str, object] | None = None
        self.offset = 0

    def __enter__(self) -> "_CarbonWorkerCursor":
        return self

    def __exit__(self, *_args: object) -> bool:
        return False

    def execute(self, sql: str, params: tuple[object, ...] | None = None) -> None:
        self.tx.executions.append((sql, tuple(params or ())))
        if "FROM partition_dataset_assets" in sql:
            self.rows = list(self.tx.readability_rows)
        elif "FROM partition_indexes" in sql:
            self.rows = list(self.tx.index_rows)
        elif "FROM partition_datasets" in sql:
            self.one = dict(self.tx.dataset)

    def fetchone(self):
        return self.one

    def fetchmany(self, size: int) -> list[dict[str, object]]:
        self.tx.fetch_sizes.append(size)
        batch = self.rows[self.offset : self.offset + size]
        self.offset += len(batch)
        return batch

    def fetchall(self) -> list[dict[str, object]]:
        return list(self.rows)


class _CarbonWorkerTx:
    def __init__(
        self,
        index_rows: list[dict[str, object]],
        *,
        readability_rows: list[dict[str, object]] | None = None,
    ) -> None:
        self.index_rows = index_rows
        self.readability_rows = readability_rows or []
        self.dataset = {"data_type": "carbon", "product_type": "sif"}
        self.executions: list[tuple[str, tuple[object, ...]]] = []
        self.fetch_sizes: list[int] = []

    def cursor(self, **_kwargs: object) -> _CarbonWorkerCursor:
        return _CarbonWorkerCursor(self)


class _CarbonWorkerStore:
    def __init__(self, tx: _CarbonWorkerTx) -> None:
        self.tx = tx

    def transaction(self):
        tx = self.tx

        class _Transaction:
            def __enter__(self):
                return tx

            def __exit__(self, *_args: object) -> bool:
                return False

        return _Transaction()


def _carbon_worker_snapshots(*codes: str) -> tuple[SimpleNamespace, ...]:
    return tuple(
        SimpleNamespace(code=code, implementation_version="1.0.0", mandatory=False)
        for code in codes
    )


def _install_carbon_worker(monkeypatch, *, snapshots, index_rows, readability_rows=None):
    from cube_web.services import quality_worker as worker

    tx = _CarbonWorkerTx(index_rows, readability_rows=readability_rows)
    completed: list[object] = []
    writes: list[tuple[str, tuple[object, ...]]] = []
    run = SimpleNamespace(dataset_id="dataset-a", output_version="output-v1", rule_snapshot=snapshots)
    rules = {
        snapshot.code: SimpleNamespace(
            implementation_version=snapshot.implementation_version,
            evaluate=lambda _context: pytest.fail("carbon rules must use the grouped stream"),
        )
        for snapshot in snapshots
    }
    if "asset_readability" in rules:
        rules["asset_readability"] = SimpleNamespace(
            implementation_version="1.0.0",
            evaluate=lambda _context: pytest.fail("staged readability findings must be reused"),
        )
    monkeypatch.setattr(worker, "require_open_gauss_domain_store", lambda: _CarbonWorkerStore(tx))
    monkeypatch.setattr(worker, "start_quality_run", lambda *_args, **_kwargs: run)
    monkeypatch.setattr(worker, "default_rule_registry", lambda: SimpleNamespace(get=rules.get))
    monkeypatch.setattr(worker, "quality_object_reader", lambda: object())
    monkeypatch.setattr(worker, "heartbeat_quality_run", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(
        worker,
        "_write_findings",
        lambda _tx, *, lease, rule_code, findings: writes.append((rule_code, tuple(findings))),
    )
    monkeypatch.setattr(worker, "finish_quality_result", lambda _tx, *, result: completed.append(result) or result)
    monkeypatch.setattr(worker, "assert_quality_result_totals", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "reduce_quality_status", lambda *_args, **_kwargs: "pass")
    monkeypatch.setattr(worker, "complete_quality_run_if_current", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(worker, "auto_ingest_after_quality_enabled", lambda: False)
    return worker, tx, completed, writes


def test_carbon_worker_streams_one_index_query_with_independent_rule_results(monkeypatch) -> None:
    snapshots = _carbon_worker_snapshots("carbon_schema", "carbon_coordinates", "carbon_sif_range")
    index_rows = [
        {
            "output_id": "index-1",
            "source_asset_id": "asset-1",
            "attributes": {
                "observation_id": "obs-1",
                "center_lon": 116,
                "center_lat": 40,
                "xco2": 1.25,
                "metadata_json": json.dumps({"measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 6.0}}),
            },
        },
        {
            "output_id": "index-2",
            "source_asset_id": "asset-1",
            "attributes": {"observation_id": "obs-2", "center_lon": 116, "center_lat": 40, "xco2": 6.0},
        },
    ]
    worker, tx, completed, writes = _install_carbon_worker(monkeypatch, snapshots=snapshots, index_rows=index_rows)
    lease = QualityLease(uuid4(), "quality-worker", 1)

    worker.execute_quality_run(lease)

    assert len([sql for sql, _params in tx.executions if "FROM partition_indexes" in sql]) == 1
    assert [code for code, _findings in writes] == ["carbon_schema", "carbon_coordinates", "carbon_sif_range"]
    assert [len(findings) for _code, findings in writes] == [0, 0, 2]
    assert sorted(finding.context["measurement_name"] for finding in writes[-1][1]) == ["SIF_771nm", "xco2"]
    assert [result.rule_code for result in completed] == ["carbon_schema", "carbon_coordinates", "carbon_sif_range"]
    assert [result.status for result in completed] == ["pass", "pass", "warn"]
    assert [result.finding_count for result in completed] == [0, 0, 2]
    assert [result.warning_count for result in completed] == [0, 0, 2]
    assert [result.error_count for result in completed] == [0, 0, 0]


def test_carbon_worker_only_evaluates_selected_optional_rules(monkeypatch) -> None:
    snapshots = _carbon_worker_snapshots("carbon_schema", "carbon_coordinates")
    index_rows = [
        {
            "output_id": "index-1",
            "source_asset_id": "asset-1",
            "attributes": {
                "observation_id": "obs-1",
                "center_lon": 181,
                "center_lat": 0,
                "xco2": 1.25,
                "metadata_json": json.dumps({"measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 6.0}}),
            },
        },
    ]
    worker, tx, completed, writes = _install_carbon_worker(monkeypatch, snapshots=snapshots, index_rows=index_rows)
    lease = QualityLease(uuid4(), "quality-worker", 1)

    worker.execute_quality_run(lease)

    assert len([sql for sql, _params in tx.executions if "FROM partition_indexes" in sql]) == 1
    assert [code for code, _findings in writes] == ["carbon_schema", "carbon_coordinates"]
    assert [len(findings) for _code, findings in writes] == [0, 1]
    assert [result.rule_code for result in completed] == ["carbon_schema", "carbon_coordinates"]
    assert [result.status for result in completed] == ["pass", "warn"]
    assert writes[1][1][0].error_code == "invalid_coordinates"


def test_carbon_worker_reuses_staged_readability_findings(monkeypatch) -> None:
    from cube_web.services.quality_rules import QualityFinding

    snapshots = (
        SimpleNamespace(code="asset_readability", implementation_version="1.0.0", mandatory=True),
        SimpleNamespace(code="carbon_schema", implementation_version="1.0.0", mandatory=False),
    )
    index_rows = [
        {
            "output_id": "index-1",
            "source_asset_id": "asset-1",
            "attributes": {"observation_id": "obs-1", "center_lon": 116, "center_lat": 40, "xco2": 417},
        },
    ]
    readability_rows = [
        {
            "dataset_id": "dataset-a",
            "output_version": "output-v1",
            "source_asset_id": "asset-1",
            "cog_uri": None,
            "source_uri": "s3://cube/cube/source/carbon/oco2.nc4",
            "source_format": "netcdf",
            "checksum": "a" * 64,
        },
    ]
    worker, tx, completed, writes = _install_carbon_worker(
        monkeypatch, snapshots=snapshots, index_rows=index_rows, readability_rows=readability_rows,
    )
    configured = [SimpleNamespace(implementation_version="1.0.0", evaluate=lambda _ctx: pytest.fail("unused"))]
    monkeypatch.setattr(worker, "default_rule_registry", lambda: SimpleNamespace(get=lambda _code: configured[0]))
    executor_calls: list[object] = []
    finding = QualityFinding("invalid_carbon_source", "bad source", source_asset_id="asset-1")

    def executor(request, pulse):
        executor_calls.append(request)
        assert pulse() is True
        return (finding,)

    lease = QualityLease(uuid4(), "quality-worker", 1)
    worker.execute_quality_run(lease, readability_executor=executor)

    assert len(executor_calls) == 1
    assert [code for code, _findings in writes] == ["asset_readability", "carbon_schema"]
    assert writes[0][1] == (finding,)
    carbon_scans = [
        sql for sql, _params in tx.executions
        if "attributes FROM partition_indexes" in sql
    ]
    assert len(carbon_scans) == 1
    assert [result.rule_code for result in completed] == ["asset_readability", "carbon_schema"]
    assert [result.status for result in completed] == ["fail", "pass"]


def test_carbon_worker_streams_and_stages_many_findings_with_consistent_counts(monkeypatch) -> None:
    snapshots = _carbon_worker_snapshots("carbon_sif_range")
    index_rows = [
        {
            "output_id": f"index-{index:05d}",
            "source_asset_id": "asset-1",
            "attributes": {
                "observation_id": f"obs-{index}",
                "center_lon": 116,
                "center_lat": 40,
                "xco2": 1.25,
                "quality_flag": None,
                "metadata_json": json.dumps({
                    "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 6.5},
                }),
            },
        }
        for index in range(1200)
    ]
    worker, tx, completed, writes = _install_carbon_worker(monkeypatch, snapshots=snapshots, index_rows=index_rows)
    lease = QualityLease(uuid4(), "quality-worker", 1)

    worker.execute_quality_run(lease)

    assert len([sql for sql, _params in tx.executions if "attributes FROM partition_indexes" in sql]) == 1
    assert tx.fetch_sizes and max(tx.fetch_sizes) <= 500
    assert [len(findings) for _code, findings in writes] == [1000, 200]
    assert all(finding.context["measurement_name"] == "SIF_771nm" for _code, findings in writes for finding in findings)
    assert len(completed) == 1
    assert completed[0].status == "warn"
    assert completed[0].finding_count == 1200
    assert completed[0].warning_count == 1200
    assert completed[0].error_count == 0


def test_write_findings_persists_bounded_batches_in_order(monkeypatch) -> None:
    from cube_web.services import quality_worker as worker

    monkeypatch.setattr(worker, "ERROR_BATCH_SIZE", 3)
    findings = tuple(
        QualityFinding(error_code=f"code-{index}", message=f"message-{index}", index_id=f"index-{index}")
        for index in range(7)
    )
    heartbeats = 0
    written: list[list[str | None]] = []

    def heartbeat(*_args, **_kwargs) -> bool:
        nonlocal heartbeats
        heartbeats += 1
        return True

    def write(_tx, *, quality_run_id, errors) -> None:
        assert quality_run_id
        written.append([error.index_id for error in errors])

    monkeypatch.setattr(worker, "heartbeat_quality_run", heartbeat)
    monkeypatch.setattr(worker, "write_quality_error_batch", write)
    lease = QualityLease(uuid4(), "quality-worker", 1)

    worker._write_findings(None, lease=lease, rule_code="rule", findings=findings)

    assert written == [
        ["index-0", "index-1", "index-2"],
        ["index-3", "index-4", "index-5"],
        ["index-6"],
    ]
    assert heartbeats == 3
