from __future__ import annotations

import json
import queue
import threading
from dataclasses import dataclass
from typing import Any, Iterable, Mapping
from urllib import request

from cube_split import runtime_config

TRACE_TIMEOUT_SEC = 2.0
TRACE_BATCH_SIZE = 200
TRACE_QUEUE_MAXSIZE = 64

_trace_queue: queue.Queue[tuple[str, list[dict[str, object]]]] = queue.Queue(maxsize=TRACE_QUEUE_MAXSIZE)
_worker_lock = threading.Lock()
_worker_started = False


def trace_url() -> str:
    """Return configured OTLP trace endpoint, or empty string when telemetry is disabled."""
    return str(runtime_config.env_text("CUBE_TILE_PROBE_URL", "") or "").strip()


@dataclass(frozen=True)
class TileProbeMetric:
    task_name: str
    tile_type: str
    method_name: str
    attributes: Mapping[str, Any] | None = None


def report_tile_metric(task_name: str, tile_type: str, method_name: str = "") -> None:
    report_tile_metrics((TileProbeMetric(task_name, tile_type, method_name),))


def report_tile_metrics(metrics: Iterable[TileProbeMetric]) -> None:
    endpoint = trace_url()
    if not endpoint:
        return
    _ensure_worker_started()
    batch: list[dict[str, object]] = []
    for metric in metrics:
        batch.append(_build_span(metric))
        if len(batch) >= TRACE_BATCH_SIZE:
            _enqueue_spans(endpoint, batch)
            batch = []
    if batch:
        _enqueue_spans(endpoint, batch)


def _ensure_worker_started() -> None:
    global _worker_started
    if _worker_started:
        return
    with _worker_lock:
        if _worker_started:
            return
        thread = threading.Thread(target=_drain_loop, name="cube-tile-probe", daemon=True)
        thread.start()
        _worker_started = True


def _enqueue_spans(endpoint: str, spans: list[dict[str, object]]) -> None:
    try:
        _trace_queue.put_nowait((endpoint, spans))
    except queue.Full:
        # Telemetry is best-effort; never block partition or ingest threads.
        return


def _drain_loop() -> None:
    while True:
        endpoint, spans = _trace_queue.get()
        try:
            _post_spans(spans, endpoint=endpoint)
        finally:
            _trace_queue.task_done()


def _build_span(metric: TileProbeMetric) -> dict[str, object]:
    attributes = [
        {
            "key": "tile.type",
            "value": {"stringValue": metric.tile_type},
        },
        {
            "key": "rpc.method",
            "value": {"stringValue": metric.method_name},
        },
    ]
    for key, value in (metric.attributes or {}).items():
        attr = _build_attribute(str(key), value)
        if attr is not None:
            attributes.append(attr)
    return {
        "name": metric.task_name,
        "attributes": attributes,
    }


def _build_attribute(key: str, value: Any) -> dict[str, object] | None:
    if value is None:
        return None
    if isinstance(value, bool):
        encoded: dict[str, object] = {"boolValue": value}
    elif isinstance(value, int):
        encoded = {"intValue": value}
    elif isinstance(value, float):
        encoded = {"doubleValue": value}
    else:
        encoded = {"stringValue": str(value)}
    return {"key": key, "value": encoded}


def _post_spans(spans: list[dict[str, object]], *, endpoint: str | None = None) -> None:
    target = endpoint if endpoint is not None else trace_url()
    if not target:
        return
    payload = {
        "resourceSpans": [
            {
                "scopeSpans": [
                    {
                        "spans": spans,
                    }
                ]
            }
        ]
    }
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = request.Request(target, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with request.urlopen(req, timeout=TRACE_TIMEOUT_SEC):
            return
    except Exception:
        return
