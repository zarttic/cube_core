"""Small, JSON-safe timing records shared by partition drivers and workers."""

from __future__ import annotations

import json
import re
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from time import perf_counter
from typing import Any, Callable, Iterator


def _format_utc_iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def utc_now_iso() -> str:
    """Return a stable UTC timestamp for persisted timing reports."""
    return _format_utc_iso(datetime.now(UTC))


def _utc_iso_microseconds(value: datetime) -> str:
    """Format an aware instant as UTC ISO8601 with fixed microsecond precision."""
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


class TimingRecorder:
    """Accumulate phase wall time without changing the surrounding workflow."""

    def __init__(
        self,
        scope: str,
        *,
        capture_compute_intervals: bool = False,
        compute_interval_attribute: str = "entity_compute_intervals",
    ) -> None:
        self.scope = scope
        started = datetime.now(UTC)
        self._started_datetime = started
        self.started_at = _format_utc_iso(started)
        self._started_tick = perf_counter()
        self._phases: dict[str, dict[str, float | int]] = {}
        self._counters: dict[str, int] = {}
        self._attributes: dict[str, Any] = {}
        self._compute_intervals: list[list[str]] | None = [] if capture_compute_intervals else None
        self._compute_interval_attribute = compute_interval_attribute
        self._finished: dict[str, Any] | None = None

    @contextmanager
    def phase(self, name: str, *, compute: bool = False) -> Iterator[None]:
        started = perf_counter()
        try:
            if compute:
                with self.compute_interval():
                    yield
            else:
                yield
        finally:
            self.add_phase(name, perf_counter() - started)

    def _monotonic_utc(self) -> datetime:
        """Anchor timestamps to the start instant so backward wall-clock steps cannot leak in."""
        elapsed = max(0.0, perf_counter() - self._started_tick)
        return self._started_datetime + timedelta(seconds=elapsed)

    @contextmanager
    def compute_interval(self) -> Iterator[None]:
        """Record one strictly positive local-compute interval when capture is enabled."""
        if self._compute_intervals is None:
            yield
            return
        started = self._monotonic_utc()
        try:
            yield
        finally:
            finished = self._monotonic_utc()
            if finished > started:
                self._compute_intervals.append([
                    _utc_iso_microseconds(started),
                    _utc_iso_microseconds(finished),
                ])

    def add_phase(self, name: str, elapsed_sec: float) -> None:
        phase = self._phases.setdefault(name, {"elapsed_sec": 0.0, "count": 0})
        phase["elapsed_sec"] = float(phase["elapsed_sec"]) + max(0.0, float(elapsed_sec))
        phase["count"] = int(phase["count"]) + 1

    def add_counter(self, name: str, amount: int = 1) -> None:
        self._counters[name] = self._counters.get(name, 0) + int(amount)

    def set_attribute(self, name: str, value: Any) -> None:
        self._attributes[name] = value

    def finish(self) -> dict[str, Any]:
        if self._finished is not None:
            return self._finished
        finished_at = _format_utc_iso(self._monotonic_utc())
        attributes = dict(self._attributes)
        if self._compute_intervals is not None:
            attributes[self._compute_interval_attribute] = self._compute_intervals
        self._finished = {
            "schema_version": 1,
            "scope": self.scope,
            "started_at": self.started_at,
            "finished_at": finished_at,
            "elapsed_sec": round(perf_counter() - self._started_tick, 6),
            "phases": {
                name: {
                    "elapsed_sec": round(float(value["elapsed_sec"]), 6),
                    "count": int(value["count"]),
                }
                for name, value in self._phases.items()
            },
            "counters": dict(self._counters),
            "attributes": attributes,
        }
        return self._finished


_WORKER_SCOPE_SUFFIX = "_worker"
_ENTITY_COMPUTE_MAX_WORKERS = 50_000
_ENTITY_COMPUTE_MAX_INTERVALS = 200_000
_ENTITY_INTERVAL_TIMESTAMP = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}(?:Z|\+00:00)$"
)
_CARBON_WORKER_SCOPE = "carbon_worker"
_CARBON_COMPUTE_INTERVALS = "carbon_compute_intervals"
_CARBON_COMPUTE_WORK_PHASES = frozenset({
    "grid.locate",
    "grid.geometry",
    "carbon.partition_observation",
    "carbon.measurement_partition",
})
_CARBON_COMPUTE_WORK_COUNTERS = frozenset({"observation_count", "grid_cell_count"})


_COMPUTE_WORK_PHASES = frozenset({
    "source.raster_open",
    "grid.cover",
    "grid.window_calculation",
    "grid.geometry",
    "entity.tile_window",
    "entity.tile_open",
    "entity.tile_read",
    "entity.tile_geometry",
    "entity.tile_mask",
    "entity.tile_data_write",
    "entity.tile_mask_write",
    "entity.tile_close",
    "entity.tile_memory_read",
    "entity.tile_write",
    "entity.tile_stream",
})
_TILE_SPAN_PHASES = ("entity.tile_write", "entity.tile_stream")


def _positive_number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    number = float(value)
    return number if number > 0.0 and number == number and number != float("inf") else 0.0


def _required_compute_spans(record: dict[str, Any]) -> int:
    """Return the minimum compute spans evidenced by counters/phases (zero for no work)."""
    required = 0
    counters = record.get("counters")
    if isinstance(counters, dict):
        for name, value in counters.items():
            if _positive_number(value) <= 0.0:
                continue
            if name == "tile_count":
                required = max(required, int(value))
            else:
                required = max(required, 1)
    phases = record.get("phases")
    if isinstance(phases, dict):
        for name, phase in phases.items():
            if not isinstance(phase, dict):
                continue
            elapsed = _positive_number(phase.get("elapsed_sec"))
            count = _positive_number(phase.get("count"))
            if name in _TILE_SPAN_PHASES:
                if count > 0.0:
                    required = max(required, int(count))
                elif elapsed > 0.0:
                    required = max(required, 1)
            elif name in _COMPUTE_WORK_PHASES and (count > 0.0 or elapsed > 0.0):
                required = max(required, 1)
    return required


def _required_carbon_compute_spans(record: dict[str, Any]) -> int:
    """Require an interval only when the carbon worker actually processed work."""
    counters = record.get("counters")
    if isinstance(counters, dict):
        for name in _CARBON_COMPUTE_WORK_COUNTERS:
            if _positive_number(counters.get(name)) > 0.0:
                return 1
    phases = record.get("phases")
    if isinstance(phases, dict):
        for name in _CARBON_COMPUTE_WORK_PHASES:
            phase = phases.get(name)
            if not isinstance(phase, dict):
                continue
            if _positive_number(phase.get("count")) > 0.0 or _positive_number(phase.get("elapsed_sec")) > 0.0:
                return 1
    return 0


def _strict_utc_datetime(value: Any, *, require_microseconds: bool = False) -> datetime | None:
    if not isinstance(value, str) or not value or value.strip() != value:
        return None
    if require_microseconds and _ENTITY_INTERVAL_TIMESTAMP.fullmatch(value) is None:
        return None
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        return None
    return parsed.astimezone(UTC)


def _dedupe_worker_records(workers: list[Any]) -> list[Any]:
    """Drop identical repeated worker timing attachments (shared shards per band)."""
    unique: list[Any] = []
    seen: set[str] = set()
    for worker in workers:
        try:
            key = json.dumps(worker, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
        except (TypeError, ValueError):
            key = repr(worker)
        if key in seen:
            continue
        seen.add(key)
        unique.append(worker)
    return unique


def _validated_compute_intervals(
    workers: Any,
    *,
    scope: str,
    interval_attribute: str,
    required_spans: Callable[[dict[str, Any]], int],
    dedupe_workers: bool = False,
) -> list[tuple[datetime, datetime]] | None:
    """Validate every worker record strictly and return all compute intervals."""
    if not isinstance(workers, (list, tuple)) or not workers:
        return None
    selected = _dedupe_worker_records(list(workers)) if dedupe_workers else list(workers)
    if len(selected) > _ENTITY_COMPUTE_MAX_WORKERS:
        return None
    intervals: list[tuple[datetime, datetime]] = []
    total_intervals = 0
    for worker in selected:
        if not isinstance(worker, dict) or worker.get("scope") != scope:
            return None
        started = _strict_utc_datetime(worker.get("started_at"))
        finished = _strict_utc_datetime(worker.get("finished_at"))
        if started is None or finished is None or finished < started:
            return None
        attributes = worker.get("attributes")
        if not isinstance(attributes, dict):
            return None
        raw_intervals = attributes.get(interval_attribute)
        if not isinstance(raw_intervals, list):
            return None
        if total_intervals + len(raw_intervals) > _ENTITY_COMPUTE_MAX_INTERVALS:
            return None
        if len(raw_intervals) < required_spans(worker):
            return None
        for interval in raw_intervals:
            if not isinstance(interval, (list, tuple)) or len(interval) != 2:
                return None
            interval_start = _strict_utc_datetime(interval[0], require_microseconds=True)
            interval_end = _strict_utc_datetime(interval[1], require_microseconds=True)
            if (
                interval_start is None
                or interval_end is None
                or interval_end <= interval_start
                or interval_start < started
                or interval_end > finished
            ):
                return None
            intervals.append((interval_start, interval_end))
        total_intervals += len(raw_intervals)
    return intervals


def _merge_compute_intervals(
    intervals: list[tuple[datetime, datetime]],
) -> tuple[datetime, datetime, float] | None:
    if not intervals:
        return None
    ordered = sorted(intervals)
    window_start, segment_end = ordered[0]
    segment_start = window_start
    union = timedelta(0)
    for interval_start, interval_end in ordered[1:]:
        if interval_start <= segment_end:
            if interval_end > segment_end:
                segment_end = interval_end
            continue
        union += segment_end - segment_start
        segment_start, segment_end = interval_start, interval_end
    union += segment_end - segment_start
    if union <= timedelta(0):
        return None
    return window_start, segment_end, union.total_seconds()


def entity_compute_window(
    workers: Any,
    *,
    logical_window: tuple[datetime, datetime] | None = None,
    extra_intervals: list[tuple[datetime, datetime]] | None = None,
) -> tuple[datetime, datetime, float] | None:
    """Return the merged local-compute window and union seconds for entity workers.

    Every supplied worker record must be a complete ``raster_worker`` timing with
    validated UTC start/finish bounds and an ``attributes.entity_compute_intervals``
    list of strictly positive UTC microsecond spans inside those bounds.  Empty
    interval lists are valid for individual no-work workers, but a scene with no
    actual compute intervals (or any incomplete/malformed record) does not qualify.
    """
    intervals = _validated_compute_intervals(
        workers,
        scope="raster_worker",
        interval_attribute="entity_compute_intervals",
        required_spans=_required_compute_spans,
    )
    if not intervals:
        return None
    # Mixed batches count the logical worker window only where it does not
    # overlap raster computation. Never substitute it for missing raster data.
    if logical_window is not None:
        intervals.append(logical_window)
    if extra_intervals is not None:
        for interval in extra_intervals:
            if not isinstance(interval, (list, tuple)) or len(interval) != 2:
                return None
            interval_start, interval_end = interval
            if (
                not isinstance(interval_start, datetime)
                or not isinstance(interval_end, datetime)
                or interval_start.utcoffset() != timedelta(0)
                or interval_end.utcoffset() != timedelta(0)
                or interval_end <= interval_start
            ):
                return None
            intervals.append((interval_start.astimezone(UTC), interval_end.astimezone(UTC)))
    return _merge_compute_intervals(intervals)


def carbon_compute_intervals(workers: Any) -> list[tuple[datetime, datetime]] | None:
    """Return validated, deduplicated carbon compute intervals for union merging."""
    intervals = _validated_compute_intervals(
        workers,
        scope=_CARBON_WORKER_SCOPE,
        interval_attribute=_CARBON_COMPUTE_INTERVALS,
        required_spans=_required_carbon_compute_spans,
        dedupe_workers=True,
    )
    if not intervals:
        return None
    return intervals


def carbon_compute_window(workers: Any) -> tuple[datetime, datetime, float] | None:
    """Return the union of valid carbon worker compute intervals.

    Shared multi-band shard records repeated across band units are deduplicated
    before validation; overlapping intervals always count once.  Any malformed
    or incomplete worker record makes the whole window untrustworthy.
    """
    intervals = carbon_compute_intervals(workers)
    if not intervals:
        return None
    return _merge_compute_intervals(intervals)


def _timing_records(value: Any) -> Iterator[dict[str, Any]]:
    """Yield nested timing records without depending on one result shape."""
    if isinstance(value, dict):
        if isinstance(value.get("scope"), str):
            yield value
        for child in value.values():
            yield from _timing_records(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield from _timing_records(child)


def _timing_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def partition_timing_from_workers(timings: Any) -> dict[str, Any] | None:
    """Build the start marker for the partition-to-ingest wall-clock metric.

    A worker timing starts immediately before the worker begins partitioning.
    The latest worker start is therefore the first instant at which every
    recorded worker has started partitioning.  No fallback timestamp is
    invented when a backend does not expose worker timings.
    """
    workers = [
        record
        for record in _timing_records(timings)
        if str(record.get("scope") or "").endswith(_WORKER_SCOPE_SUFFIX)
        and _timing_datetime(record.get("started_at")) is not None
    ]
    if not workers:
        return None
    latest = max(workers, key=lambda record: _timing_datetime(record["started_at"]))
    return {
        "schema_version": 1,
        "scope": "partition_to_ingest",
        "started_at": latest["started_at"],
        "finished_at": None,
        "elapsed_sec": None,
        "start_condition": "all_workers_started_partitioning",
        "end_condition": "all_ingest_completed",
        "worker_count": len(workers),
        "worker_scopes": sorted({str(record["scope"]) for record in workers}),
    }


def finish_partition_timing(timing: dict[str, Any] | None, finished_at: Any) -> dict[str, Any] | None:
    """Attach the ingest completion timestamp and elapsed seconds."""
    if not isinstance(timing, dict):
        return None
    started = _timing_datetime(timing.get("started_at"))
    finished = _timing_datetime(finished_at)
    if started is None or finished is None or finished < started:
        return dict(timing)
    completed = dict(timing)
    completed["finished_at"] = finished_at
    completed["elapsed_sec"] = round((finished - started).total_seconds(), 6)
    return completed
