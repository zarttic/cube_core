from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Event, Thread
from time import monotonic
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from cube_split import runtime_config
from cube_split.jobs.ray_read_only import ReadOnlyTransferNotEligible
from cube_split.logging_config import logging_context
from psycopg.rows import dict_row

from cube_web.services.config_store import auto_ingest_after_quality_enabled, get_enabled_optional_quality_rules
from cube_web.services.ingest_worker import _resolve_ingest_max_workers, process_queued_ingest_scenes
from cube_web.services.partition_domain_store import get_partition_domain_store
from cube_web.services.quality_contracts import QualityResult
from cube_web.services.quality_ingest_bridge import create_ingest_runs_after_quality
from cube_web.services.quality_object_reader import QualityObjectReader, quality_object_reader
from cube_web.services.quality_repository import (
    ERROR_BATCH_SIZE,
    NewQualityError,
    QualityCompletionConflict,
    QualityLease,
    StaleQualityLease,
    _allocate_quality_run,
    assert_quality_result_totals,
    complete_quality_run_if_current,
    finish_quality_result,
    finish_quality_results_batch,
    require_open_gauss_domain_store,
    set_quality_lease_on_transaction,
    start_quality_run,
    write_quality_error_batch,
)
from cube_web.services.quality_rules import (
    CARBON_INDEX_RULE_CODES,
    DEFAULT_RULE_SET_VERSION,
    QualityFinding,
    RuleContext,
    default_rule_registry,
    evaluate_carbon_index_rules,
    reduce_quality_status,
    snapshot_rules,
)

logger = logging.getLogger(__name__)

DEFAULT_QUALITY_MAX_WORKERS = 4
_DEFAULT_FINISH_QUALITY_RESULT = finish_quality_result

_DISPATCH_WAKEUP = Event()
_EXECUTE_WAKEUP = Event()
_INGEST_WAKEUP = Event()


def notify_quality_dispatch() -> None:
    _DISPATCH_WAKEUP.set()


def notify_quality_execute() -> None:
    _EXECUTE_WAKEUP.set()


def notify_ingest_ready() -> None:
    _INGEST_WAKEUP.set()


def _resolve_quality_max_workers() -> int:
    raw = runtime_config.env_text("CUBE_WEB_QUALITY_MAX_WORKERS")
    if not raw:
        return DEFAULT_QUALITY_MAX_WORKERS
    try:
        return max(1, int(raw))
    except ValueError:
        return DEFAULT_QUALITY_MAX_WORKERS


def _safe_execution_error(exc: Exception, prefix: str) -> str:
    """Return an actionable error without persisting credentials or object URIs."""
    details: list[str] = []
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        exception_type = type(current).__name__
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", exception_type) is None:
            exception_type = "Exception"
        message = " ".join(str(current).split())
        message = re.sub(
            r"(?i)\b(?:password|passwd|secret|token|access[_-]?key)\s*[:=]\s*[^\s,;]+",
            "[credential redacted]",
            message,
        )
        message = re.sub(r"(?i)s3://[^\s\"'<>]+", "[object URI redacted]", message)
        message = re.sub(r"(?i)\b(?:postgres(?:ql)?|mysql|mariadb|redis)://[^\s\"'<>]+", "[connection URI redacted]", message)
        message = message[:1000]
        details.append(f"{exception_type}: {message}" if message else exception_type)
        current = current.__cause__ or current.__context__
    return f"{prefix} ({'; caused by '.join(details)})"


def claim_quality_runs(tx, *, worker_id: str, limit: int = 10, lease_seconds: int = 300) -> list[QualityLease]:
    now = datetime.now(UTC)
    stale_before = now - timedelta(seconds=lease_seconds)
    with tx.cursor(row_factory=dict_row) as cur:
        cur.execute(
            "SELECT quality_run_id FROM partition_quality_runs WHERE "
            "(status = 'pending' AND available_at <= %s) OR (status = 'running' AND claimed_at < %s) "
            "ORDER BY available_at, created_at FOR UPDATE SKIP LOCKED LIMIT %s",
            (now, stale_before, limit),
        )
        identifiers = [row["quality_run_id"] for row in cur.fetchall()]
        leases: list[QualityLease] = []
        for quality_run_id in identifiers:
            cur.execute(
                "UPDATE partition_quality_runs SET claimed_by = %s, claimed_at = %s, attempt_count = attempt_count + 1 "
                "WHERE quality_run_id = %s RETURNING attempt_count",
                (worker_id, now, quality_run_id),
            )
            row = cur.fetchone()
            leases.append(QualityLease(quality_run_id, worker_id, int(row["attempt_count"])))
    return leases


def heartbeat_quality_run(tx, *, lease: QualityLease, now: datetime) -> bool:
    with tx.cursor() as cur:
        cur.execute(
            "UPDATE partition_quality_runs SET claimed_at = %s WHERE quality_run_id = %s AND claimed_by = %s "
            "AND attempt_count = %s AND status = 'running'",
            (now, lease.quality_run_id, lease.claimed_by, lease.attempt_count),
        )
        return cur.rowcount == 1


def dispatch_quality_events(*, worker_id: str, limit: int = 100, now: datetime | None = None) -> int:
    now = now or datetime.now(UTC)
    base_store = get_partition_domain_store()
    store = require_open_gauss_domain_store()
    # 启用可选规则的读取是全局配置（实测 ~23 ms/次），原来每个事件都查一次：
    # 一轮 100 条就是 ~2.3 s 的纯配置读取，新产生的 output-version.completed 事件
    # 只能等这一轮跑完（实测 event→delivered 1.31 s、质检 run→start 1.4 s）。
    enabled_optional = get_enabled_optional_quality_rules()
    allocated = 0
    for event in base_store.claim_outbox(worker_id, limit=limit):
        try:
            with store.transaction() as tx:
                with tx.cursor(row_factory=dict_row) as cur:
                    cur.execute("SELECT data_type, product_type FROM partition_datasets WHERE dataset_id = %s", (event["dataset_id"],))
                    dataset = cur.fetchone()
                if dataset is None:
                    raise RuntimeError("dataset disappeared before quality dispatch")
                snapshots = snapshot_rules(                    default_rule_registry(),
                    data_type=dataset["data_type"],
                    product_type=dataset.get("product_type"),
                    enabled_optional_rules=enabled_optional,
                )
                _, created = _allocate_quality_run(
                    tx,
                    dataset_id=event["dataset_id"],
                    output_version=event["output_version"],
                    expected_current_output_version=None,
                    quality_run_id=uuid5(NAMESPACE_URL, f"cube-quality:{event['event_id']}"),
                    trigger_event_id=UUID(str(event["event_id"])),
                    trigger="automatic",
                    requested_by="system:partition-outbox",
                    rule_set_version=DEFAULT_RULE_SET_VERSION,
                    rule_snapshot=snapshots,
                )
            base_store.acknowledge_outbox(event["event_id"])
            allocated += int(created)
        except Exception as exc:
            logger.exception(
                "quality outbox dispatch failed for event_id=%s dataset_id=%s output_version=%s",
                event.get("event_id"),
                event.get("dataset_id"),
                event.get("output_version"),
            )
            try:
                base_store.retry_outbox(
                    event["event_id"],
                    _safe_execution_error(exc, "quality outbox dispatch failed"),
                    available_at=(now + timedelta(seconds=30)).isoformat(),
                )
            except Exception:
                logger.exception("quality outbox retry failed for event_id=%s", event.get("event_id"))
    if allocated:
        logger.info("quality.events_dispatched count=%s worker_id=%s", allocated, worker_id)
    return allocated


def _download_wait_clock(reader: Any) -> Callable[[], float] | None:
    if not isinstance(reader, QualityObjectReader):
        return None
    clock = getattr(reader, "download_wait_seconds", None)
    return clock if callable(clock) else None


def _rule_metrics(clock: Callable[[], float] | None, started: float | None) -> dict[str, Any]:
    if clock is None or started is None:
        return {}
    return {"download_wait_sec": round(max(0.0, clock() - started), 6)}


def _errors_from_findings(quality_run_id: UUID, rule_code: str, findings: tuple[QualityFinding, ...]) -> tuple[NewQualityError, ...]:
    return tuple(
        NewQualityError(
            quality_error_id=uuid4(),
            quality_run_id=quality_run_id,
            rule_code=rule_code,
            error_code=finding.error_code,
            message=finding.message,
            source_asset_id=finding.source_asset_id,
            band_code=finding.band_code,
            tile_id=finding.tile_id,
            index_id=finding.index_id,
            output_id=finding.output_id,
            row_number=finding.row_number,
            field=finding.field,
            context=None if finding.context is None else dict(finding.context),
        )
        for finding in findings
    )


def _write_findings(tx, *, lease: QualityLease, rule_code: str, findings: tuple[QualityFinding, ...]) -> None:
    for offset in range(0, len(findings), ERROR_BATCH_SIZE):
        errors = _errors_from_findings(
            lease.quality_run_id,
            rule_code,
            findings[offset : offset + ERROR_BATCH_SIZE],
        )
        if not heartbeat_quality_run(tx, lease=lease, now=datetime.now(UTC)):
            raise RuntimeError(f"quality run lease expired: {lease.quality_run_id}")
        write_quality_error_batch(tx, quality_run_id=lease.quality_run_id, errors=errors)


def _evaluate_carbon_rule_group(
    tx,
    *,
    lease: QualityLease,
    snapshots: tuple[Any, ...],
    context: RuleContext,
    download_clock: Callable[[], float] | None,
) -> dict[str, QualityResult]:
    """Stage independent carbon rule results from one bounded streaming scan."""
    started = datetime.now(UTC)
    download_wait_started = download_clock() if download_clock is not None else None
    codes = tuple(snapshot.code for snapshot in snapshots)
    buffers: dict[str, list[QualityFinding]] = {code: [] for code in codes}
    counts: dict[str, int] = {code: 0 for code in codes}
    events = evaluate_carbon_index_rules(context, codes)
    try:
        for code, finding in events:
            buffer = buffers.get(code)
            if buffer is None:
                continue
            counts[code] += 1
            buffer.append(finding)
            if len(buffer) >= ERROR_BATCH_SIZE:
                _write_findings(tx, lease=lease, rule_code=code, findings=tuple(buffer))
                buffer.clear()
        completed = datetime.now(UTC)
        results: dict[str, QualityResult] = {}
        for snapshot in snapshots:
            buffer = buffers[snapshot.code]
            _write_findings(tx, lease=lease, rule_code=snapshot.code, findings=tuple(buffer))
            buffer.clear()
            finding_count = counts[snapshot.code]
            errors = finding_count if snapshot.mandatory else 0
            warnings = finding_count if not snapshot.mandatory else 0
            status = "fail" if errors else "warn" if warnings else "pass"
            results[snapshot.code] = QualityResult(
                quality_run_id=lease.quality_run_id,
                rule_code=snapshot.code,
                status=status,
                finding_count=finding_count,
                error_count=errors,
                warning_count=warnings,
                metrics=_rule_metrics(download_clock, download_wait_started),
                execution_error=None,
                started_at=started,
                completed_at=completed,
            )
        return results
    finally:
        close = getattr(events, "close", None)
        if close is not None:
            close()


def _finalize_failed_quality_run(
    store: Any,
    *,
    lease: QualityLease,
    results: list[QualityResult],
    exc: Exception,
) -> None:
    """Finalize a failed run in a fresh transaction.

    A database error aborts the transaction used by the rule runner.  Calling
    ``complete_quality_run_if_current`` on that same connection only raises
    ``current transaction is aborted`` and leaves the run in ``running``.  A
    new connection/transaction is the recovery boundary.
    """
    try:
        with store.transaction() as tx:
            # The execution transaction is rolled back on failure. Recreate any
            # rule-level terminal rows before closing the run so the quality
            # detail page still shows which rule failed.
            set_quality_lease_on_transaction(tx, lease)
            for result in results:
                finish_quality_result(tx, result=result)
            complete_quality_run_if_current(
                tx,
                quality_run_id=lease.quality_run_id,
                terminal_status="error",
                error_count=sum(r.error_count for r in results),
                warning_count=sum(r.warning_count for r in results),
                results_complete=False,
                execution_error=_safe_execution_error(exc, "quality run execution failed"),
                completed_at=datetime.now(UTC),
            )
        logger.warning(
            "quality.run_failed error=%s",
            _safe_execution_error(exc, "quality run execution failed"),
        )
    except (StaleQualityLease, QualityCompletionConflict):
        logger.debug("quality run was finalized elsewhere: %s", lease.quality_run_id)
    except Exception:
        logger.exception("Unable to finalize failed quality run %s", lease.quality_run_id)
        # Do not report a successful worker iteration when the durable
        # terminal transition failed. The lease can then be reconciled/retried.
        raise


@dataclass(frozen=True)
class QualityReadabilityRequest:
    quality_run_id: UUID
    dataset_id: str
    output_version: str
    rule_version: str
    data_type: str
    rows: tuple[dict[str, Any], ...]
    lease: QualityLease | None = None
    requested_by: str | None = None


@dataclass(frozen=True)
class ReadabilityResult:
    findings: tuple[QualityFinding, ...]
    verify_at_write: Callable[[Any], None]


ReadabilityExecutor = Callable[[QualityReadabilityRequest, Callable[[], bool]], Iterable[QualityFinding] | ReadabilityResult]


@dataclass(frozen=True)
class PrefetchedReadability:
    request: QualityReadabilityRequest
    started_at: datetime
    findings: tuple[QualityFinding, ...]
    verify_at_write: Callable[[Any], None] | None = None


def _readability_rows(cur, *, dataset_id: str, output_version: str, lock: bool = False) -> tuple[dict[str, Any], ...]:
    suffix = " FOR SHARE OF a" if lock else ""
    cur.execute(
        """
        SELECT a.dataset_id, %s::text AS output_version, a.source_asset_id, a.cog_uri,
               a.source_uri, a.source_format, a.checksum
        FROM partition_dataset_assets a
        WHERE a.dataset_id = %s AND EXISTS (
          SELECT 1 FROM partition_indexes i WHERE i.dataset_id=a.dataset_id
            AND i.output_version=%s AND i.source_asset_id=a.source_asset_id
        ) ORDER BY a.source_asset_id
        """ + suffix,
        (output_version, dataset_id, output_version),
    )
    return tuple(dict(item) for item in cur.fetchall())


def _prefetch_readability(
    store: Any, lease: QualityLease, run: Any, execute: ReadabilityExecutor,
) -> PrefetchedReadability | None:
    """Release the database transaction while the reserved Worker computes."""
    snapshot = next((rule for rule in run.rule_snapshot if rule.code == "asset_readability"), None)
    if snapshot is None:
        return None
    rule = default_rule_registry().get(snapshot.code)
    if rule is None or rule.implementation_version != snapshot.implementation_version:
        raise RuntimeError("quality readability rule implementation unavailable")
    with store.transaction() as tx:
        if not heartbeat_quality_run(tx, lease=lease, now=datetime.now(UTC)):
            raise StaleQualityLease("quality worker no longer owns the lease")
        with tx.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT data_type FROM partition_datasets WHERE dataset_id = %s", (run.dataset_id,))
            dataset = cur.fetchone()
            if dataset is None:
                raise RuntimeError("quality dataset disappeared before Worker dispatch")
            rows = _readability_rows(cur, dataset_id=run.dataset_id, output_version=run.output_version)
    next_heartbeat = monotonic() + 2.0

    def pulse() -> bool:
        nonlocal next_heartbeat
        if monotonic() < next_heartbeat:
            return True
        with store.transaction() as tx:
            alive = heartbeat_quality_run(tx, lease=lease, now=datetime.now(UTC))
        if alive:
            next_heartbeat = monotonic() + 2.0
        return alive

    request = QualityReadabilityRequest(
        lease.quality_run_id, run.dataset_id, run.output_version, snapshot.implementation_version,
        dataset["data_type"], rows, lease, getattr(run, "requested_by", None),
    )
    started = datetime.now(UTC)
    try:
        outcome = execute(request, pulse)
        findings = outcome.findings if isinstance(outcome, ReadabilityResult) else tuple(outcome)
    except ReadOnlyTransferNotEligible:
        # Only a local preflight rejection (no Ray refs launched) can fall back.
        return None
    sources = {item.get("source_asset_id") for item in rows}
    if any(not isinstance(item, QualityFinding) or item.source_asset_id not in sources for item in findings):
        raise RuntimeError("quality readability executor returned findings outside its snapshot")
    return PrefetchedReadability(
        request, started, findings, outcome.verify_at_write if isinstance(outcome, ReadabilityResult) else None,
    )


def execute_quality_run(lease: QualityLease, *, readability_executor: ReadabilityExecutor | None = None) -> None:
    store = require_open_gauss_domain_store()
    results: list[QualityResult] = []

    # Commit the running transition separately. This makes the error path able
    # to finalize even when the execution transaction is later aborted.
    try:
        with store.transaction() as tx:
            run = start_quality_run(tx, lease=lease, started_at=datetime.now(UTC))
    except (StaleQualityLease, QualityCompletionConflict):
        raise
    except Exception as exc:
        _finalize_failed_quality_run(store, lease=lease, results=results, exc=exc)
        return

    try:
        prefetched = _prefetch_readability(store, lease, run, readability_executor) if readability_executor else None
        with store.transaction() as tx:
            if prefetched is not None and prefetched.verify_at_write is not None:
                prefetched.verify_at_write(tx)
            if prefetched is not None and not heartbeat_quality_run(tx, lease=lease, now=datetime.now(UTC)):
                raise StaleQualityLease("quality lease changed before writing Worker findings")
            # The lease marker lives on the transaction, so it must be
            # re-established here: this transaction is separate from the one
            # that ran start_quality_run and may be handed a different pooled
            # connection. Without it every rule write fails the lease fence.
            set_quality_lease_on_transaction(tx, lease)
            with tx.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    "SELECT data_type, product_type FROM partition_datasets WHERE dataset_id = %s"
                    + (" FOR UPDATE" if prefetched is not None else ""),
                    (run.dataset_id,),
                )
                dataset = cur.fetchone()
                if prefetched is not None:
                    current_rows = _readability_rows(
                        cur, dataset_id=run.dataset_id, output_version=run.output_version, lock=True,
                    )
                    if (dataset is None or dataset["data_type"] != prefetched.request.data_type
                            or current_rows != prefetched.request.rows):
                        raise RuntimeError("quality asset snapshot changed while Worker computation was in flight")
            if dataset is None:
                raise RuntimeError(f"quality dataset disappeared: {run.dataset_id}")
            registry = default_rule_registry()
            object_reader = quality_object_reader()
            want_pixel_samples = dataset["data_type"] != "carbon" and any(
                snapshot.code in {"nodata_ratio", "pixel_anomaly"}
                for snapshot in run.rule_snapshot
            )
            if isinstance(object_reader, QualityObjectReader) and want_pixel_samples:
                object_reader.prefetch_pixel_samples = True
            use_batch_persist = finish_quality_result is _DEFAULT_FINISH_QUALITY_RESULT
            pending_results: list[QualityResult] = []
            created_ingest_count = 0
            download_clock = _download_wait_clock(object_reader)
            carbon_snapshots = tuple(
                snapshot for snapshot in run.rule_snapshot if snapshot.code in CARBON_INDEX_RULE_CODES
            )
            for carbon_snapshot in carbon_snapshots:
                carbon_rule = registry.get(carbon_snapshot.code)
                if carbon_rule is None or carbon_rule.implementation_version != carbon_snapshot.implementation_version:
                    raise RuntimeError(f"quality rule implementation unavailable: {carbon_snapshot.code}")
            carbon_results: dict[str, QualityResult] = {}
            for snapshot in run.rule_snapshot:
                rule = registry.get(snapshot.code)
                if rule is None or rule.implementation_version != snapshot.implementation_version:
                    raise RuntimeError(f"quality rule implementation unavailable: {snapshot.code}")
                started = datetime.now(UTC)
                download_wait_started = download_clock() if download_clock is not None else None
                try:
                    if snapshot.code in CARBON_INDEX_RULE_CODES:
                        if not carbon_results:
                            carbon_results.update(_evaluate_carbon_rule_group(
                                tx,
                                lease=lease,
                                snapshots=carbon_snapshots,
                                context=RuleContext(
                                    run.dataset_id,
                                    run.output_version,
                                    dataset["data_type"],
                                    dataset.get("product_type"),
                                    tx,
                                    object_reader,
                                ),
                                download_clock=download_clock,
                            ))
                        if use_batch_persist:
                            pending_results.append(carbon_results[snapshot.code])
                        else:
                            results.append(finish_quality_result(tx, result=carbon_results[snapshot.code]))
                        continue
                    if prefetched is not None and snapshot.code == "asset_readability":
                        started, findings = prefetched.started_at, prefetched.findings
                        download_wait_started = None
                    else:
                        findings = tuple(
                            rule.evaluate(
                                RuleContext(
                                    run.dataset_id,
                                    run.output_version,
                                    dataset["data_type"],
                                    dataset.get("product_type"),
                                    tx,
                                    object_reader,
                                )
                            )
                        )
                    _write_findings(tx, lease=lease, rule_code=snapshot.code, findings=findings)
                    errors = len(findings) if snapshot.mandatory else 0
                    warnings = len(findings) if not snapshot.mandatory else 0
                    status = "fail" if errors else "warn" if warnings else "pass"
                    execution_error = None
                except Exception as rule_error:
                    failed_result = QualityResult(
                        quality_run_id=lease.quality_run_id,
                        rule_code=snapshot.code,
                        status="error",
                        finding_count=0,
                        error_count=0,
                        warning_count=0,
                        metrics=_rule_metrics(download_clock, download_wait_started),
                        execution_error=_safe_execution_error(rule_error, "quality rule execution failed"),
                        started_at=started,
                        completed_at=datetime.now(UTC),
                    )
                    if use_batch_persist:
                        pending_results.append(failed_result)
                        results.extend(finish_quality_results_batch(tx, results=pending_results))
                        pending_results.clear()
                    else:
                        results.append(finish_quality_result(tx, result=failed_result))
                    raise RuntimeError(f"quality rule failed: {snapshot.code}") from rule_error
                result = QualityResult(
                    quality_run_id=lease.quality_run_id,
                    rule_code=snapshot.code,
                    status=status,
                    finding_count=len(findings),
                    error_count=errors,
                    warning_count=warnings,
                    metrics=_rule_metrics(download_clock, download_wait_started),
                    execution_error=execution_error,
                    started_at=started,
                    completed_at=datetime.now(UTC),
                )
                if use_batch_persist:
                    pending_results.append(result)
                else:
                    results.append(finish_quality_result(tx, result=result))
            if pending_results:
                results.extend(finish_quality_results_batch(tx, results=pending_results))
                pending_results.clear()
            error_count = sum(result.error_count for result in results)
            warning_count = sum(result.warning_count for result in results)
            assert_quality_result_totals(
                tx,
                lease.quality_run_id,
                error_count=error_count,
                warning_count=warning_count,
            )
            terminal_status = reduce_quality_status(results, None)
            is_current = complete_quality_run_if_current(
                tx,
                quality_run_id=lease.quality_run_id,
                terminal_status=terminal_status,
                error_count=error_count,
                warning_count=warning_count,
                results_complete=True,
                execution_error=None,
                completed_at=datetime.now(UTC),
            )
            with tx.cursor() as cur:
                cur.execute(
                    "UPDATE partition_data_unit_grid_status g SET quality_status=%s,error_message=%s,updated_at=now() "
                    "WHERE g.dataset_id=%s AND g.output_version=%s AND g.partition_status='completed' "
                    "AND NOT EXISTS (SELECT 1 FROM partition_quality_runs newer "
                    "JOIN partition_quality_runs current ON current.quality_run_id=%s "
                    "WHERE newer.dataset_id=g.dataset_id AND newer.output_version=g.output_version "
                    "AND newer.quality_sequence > current.quality_sequence)",
                    (
                        terminal_status,
                        None if terminal_status in {"pass", "warn"} else "quality validation failed",
                        run.dataset_id,
                        run.output_version,
                        lease.quality_run_id,
                    ),
                )
            if is_current and auto_ingest_after_quality_enabled():
                created_ingest_count = create_ingest_runs_after_quality(
                    tx,
                    quality_run_id=lease.quality_run_id,
                    dataset_id=run.dataset_id,
                    output_version=run.output_version,
                    quality_status=terminal_status,
                )
            logger.info("quality.run_finished status=%s", terminal_status)
        if created_ingest_count:
            notify_ingest_ready()
    except (StaleQualityLease, QualityCompletionConflict):
        raise
    except Exception as exc:
        _finalize_failed_quality_run(store, lease=lease, results=results, exc=exc)


DEFAULT_POLL_SECONDS = 1.0
MIN_POLL_SECONDS = 0.05


def _resolve_poll_seconds() -> float:
    """Worker 轮询间隔：环境变量 CUBE_WEB_WORKER_POLL_SECONDS，默认 1.0 s。

    质检/入库是轮询驱动的：“入队→开始执行”的延迟是轮询间隔的整数倍（实测两段合计可占 2–3 s），
    因此这是“剖分→入库”端到端墙钟上最廉价的一档调节。
    """
    raw = runtime_config.env_text("CUBE_WEB_WORKER_POLL_SECONDS")
    if not raw:
        return DEFAULT_POLL_SECONDS
    try:
        return max(MIN_POLL_SECONDS, float(raw))
    except ValueError:
        return DEFAULT_POLL_SECONDS


class QualityRuntime:
    def __init__(
        self,
        *,
        worker_id: str = "cube-web-quality",
        poll_seconds: float | None = None,
        execution_workers: int | None = None,
        ingest_workers: int | None = None,
        readability_executor: ReadabilityExecutor | None = None,
        ingest_executor: Callable[[], int] | None = None,
        reconcile_postprocess: Callable[[], None] | None = None,
    ) -> None:
        self.worker_id = worker_id
        self.poll_seconds = _resolve_poll_seconds() if poll_seconds is None else max(MIN_POLL_SECONDS, float(poll_seconds))
        self.execution_workers = max(1, execution_workers or _resolve_quality_max_workers())
        self.ingest_workers = max(1, ingest_workers or _resolve_ingest_max_workers())
        self._readability_executor = readability_executor
        self._ingest_executor = ingest_executor
        self._reconcile_postprocess = reconcile_postprocess
        self._stop = Event()
        self._threads: list[Thread] = []

    def start(self) -> None:
        if self._threads:
            return
        self._stop.clear()
        self._threads = [
            Thread(target=self._dispatch_loop, name="cube-web-quality-dispatch", daemon=True),
            Thread(target=self._execute_loop, name="cube-web-quality-execute", daemon=True),
            Thread(target=self._ingest_loop, name="cube-web-ingest", daemon=True),
        ]
        if self._reconcile_postprocess is not None:
            self._threads.append(Thread(target=self._postprocess_loop, name="cube-web-postprocess-reconcile", daemon=True))
        for thread in self._threads:
            thread.start()

    def stop(self) -> None:
        self._stop.set()
        _DISPATCH_WAKEUP.set()
        _EXECUTE_WAKEUP.set()
        _INGEST_WAKEUP.set()
        for thread in self._threads:
            thread.join(timeout=max(1.0, self.poll_seconds * 4))
        self._threads = []

    def _dispatch_loop(self) -> None:
        while not self._stop.is_set():
            _DISPATCH_WAKEUP.clear()
            try:
                # 每轮少处理一些事件：一轮的时长不再随 backlog 线性增长，
                # 新事件（output-version.completed）等的是一轮短迭代而不是一整批。
                allocated = dispatch_quality_events(worker_id=f"{self.worker_id}:dispatch", limit=20)
                if allocated:
                    notify_quality_execute()
            except Exception:
                logger.exception("quality outbox dispatch failed")
            if not self._stop.is_set():
                _DISPATCH_WAKEUP.wait(self.poll_seconds)

    def _execute_loop(self) -> None:
        while not self._stop.is_set():
            _EXECUTE_WAKEUP.clear()
            try:
                store = require_open_gauss_domain_store()
                with store.transaction() as tx:
                    leases = claim_quality_runs(tx, worker_id=f"{self.worker_id}:execute", limit=10)
                if leases:
                    logger.info("quality.leases_claimed count=%s worker_id=%s", len(leases), f"{self.worker_id}:execute")
                self._execute_claimed_runs(leases)
            except Exception:
                logger.exception("quality worker iteration failed")
            if not self._stop.is_set():
                _EXECUTE_WAKEUP.wait(self.poll_seconds)

    def _execute_claimed_runs(self, leases: list[QualityLease]) -> None:
        if self._stop.is_set() or not leases:
            return
        if self.execution_workers == 1:
            for lease in leases:
                if self._stop.is_set():
                    return
                self._execute_claimed_run(lease)
            return
        for offset in range(0, len(leases), self.execution_workers):
            if self._stop.is_set():
                return
            active = leases[offset : offset + self.execution_workers]
            with ThreadPoolExecutor(max_workers=len(active), thread_name_prefix="cube-web-quality-run") as pool:
                futures = [pool.submit(self._execute_claimed_run, lease) for lease in active]
                for future in futures:
                    future.result()

    def _execute_claimed_run(self, lease: QualityLease) -> None:
        with logging_context(quality_run_id=str(lease.quality_run_id), worker_id=lease.claimed_by):
            try:
                logger.info("quality.run_started")
                if self._readability_executor is None:
                    execute_quality_run(lease)
                else:
                    execute_quality_run(lease, readability_executor=self._readability_executor)
            except (StaleQualityLease, QualityCompletionConflict):
                logger.debug("quality lease was completed or replaced before execution: %s", lease.quality_run_id)
            except Exception:
                # One bad run must not abort the remainder of a claimed batch.  The
                # run-level handler normally persists an error status; this log is
                # the fallback signal when even that terminal transition failed.
                logger.exception("quality run worker failed for %s", lease.quality_run_id)

    def _ingest_loop(self) -> None:
        while not self._stop.is_set():
            _INGEST_WAKEUP.clear()
            try:
                if self._ingest_executor is None:
                    process_queued_ingest_scenes(limit=10, max_workers=self.ingest_workers)
                else:
                    self._ingest_executor()
            except Exception:
                logger.exception("ingest worker iteration failed")
            if not self._stop.is_set():
                _INGEST_WAKEUP.wait(self.poll_seconds)

    def _postprocess_loop(self) -> None:
        assert self._reconcile_postprocess is not None
        while not self._stop.is_set():
            try:
                self._reconcile_postprocess()
            except Exception as exc:
                logger.warning("postprocess.reconcile_deferred error_type=%s", type(exc).__name__)
            self._stop.wait(self.poll_seconds)
