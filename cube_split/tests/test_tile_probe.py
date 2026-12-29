"""Unit tests for asynchronous, configurable tile_probe telemetry."""

from __future__ import annotations

import json
import threading

from cube_split import tile_probe


def test_tile_probe_disabled_when_url_unset(monkeypatch) -> None:
    called: list[object] = []
    monkeypatch.delenv("CUBE_TILE_PROBE_URL", raising=False)
    monkeypatch.setattr(tile_probe, "_post_spans", lambda *args, **kwargs: called.append((args, kwargs)))

    tile_probe.report_tile_metrics(
        [tile_probe.TileProbeMetric("cube.test", "ingest", "merge", {"cube.band": "B04"})]
    )

    assert called == []


def test_tile_probe_posts_asynchronously_when_configured(monkeypatch) -> None:
    received: list[tuple[str, bytes]] = []
    done = threading.Event()

    class _FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def fake_urlopen(req, timeout=None):
        received.append((req.full_url, req.data))
        done.set()
        return _FakeResponse()

    monkeypatch.setenv("CUBE_TILE_PROBE_URL", "http://127.0.0.1:19999/api/v1/traces")
    monkeypatch.setattr(tile_probe.request, "urlopen", fake_urlopen)

    tile_probe.report_tile_metrics(
        [tile_probe.TileProbeMetric("cube.test", "ingest", "merge", {"cube.band": "B04", "cube.count": 3})]
    )

    assert done.wait(timeout=3.0), "async tile probe worker did not send payload in time"
    url, raw = received[0]
    assert url == "http://127.0.0.1:19999/api/v1/traces"
    payload = json.loads(raw.decode("utf-8"))
    spans = payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
    assert len(spans) == 1
    assert spans[0]["name"] == "cube.test"
