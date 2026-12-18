from types import SimpleNamespace

import pytest
from cube_split.jobs.ray_read_only import RayWorkAbandoned, run_read_only_shards

from cube_web.services.quality_rules import evaluate_asset_readability_rows
from cube_web.services.ray_quality_compute import evaluate_readability_on_ray


class LocalRay:
    """Use Ray's interface without any service or external network in unit tests."""

    def __init__(self):
        self.pending = {}
        self.peak = 0
        self.seq = 0
        self.cancelled = []
        self.sent = []
        self.requests = []

    def remote(self, fn):
        self.fn = fn
        return self

    def options(self, **opts):
        self.requests.append(opts)
        return SimpleNamespace(remote=self.submit)

    def submit(self, payload):
        i = self.seq
        self.seq += 1
        self.sent.append(payload)
        self.pending[i] = payload
        self.peak = max(self.peak, len(self.pending))
        return i

    def wait(self, refs, *, num_returns, timeout):
        assert num_returns == 1 and 0 < timeout <= 0.25
        return refs[-1:], refs[:-1]  # Complete out of order intentionally.

    def get(self, ref):
        return self.fn(self.pending.pop(ref))

    def cancel(self, ref, *, force):
        assert not force
        self.cancelled.append(ref)
        self.pending.pop(ref)


def test_scoped_readability_shards_match_local_rule_and_use_one_slot_per_ref(monkeypatch):
    def inspect(uri, _format, *, expected_checksum):
        assert expected_checksum == "a" * 64
        if uri.endswith("broken.tif"):
            raise ValueError("sensitive details")
    reader = SimpleNamespace(inspect=inspect)
    monkeypatch.setattr("cube_web.services.ray_quality_compute.quality_object_reader", lambda: reader)
    rows = [
        {"source_asset_id": str(i), "dataset_id": "dataset-a", "output_version": "v-a", "cog_uri": f"s3://fixture/{name}.tif",
         "source_format": "cog", "checksum": digest, "private_context": "not a required worker field"}
        for i, (name, digest) in enumerate([("good", "a" * 64), ("broken", "a" * 64), ("valid-uri", "bad")])
    ]
    ray = LocalRay()
    output = evaluate_readability_on_ray(
        ray, run_id="run-a", dataset_id="dataset-a", output_version="v-a", rule_version="1.0.0",
        data_type="optical", scoped_rows=rows, worker_resource="worker_slot", granted_slots=2,
        lease_alive=lambda: True, timeout_seconds=5, shard_rows=1,
    )
    assert output == list(evaluate_asset_readability_rows(rows, data_type="optical", object_reader=reader))
    assert [finding.source_asset_id for finding in output] == ["1", "2"]
    assert "sensitive details" not in str(output)
    assert ray.peak == 2
    assert ray.requests == [{"num_cpus": 1, "resources": {"worker_slot": 1}}]
    assert all("private_context" not in shard.rows[0] for shard in ray.sent)


def test_invalid_rule_version_fails_without_passing_readability_results(monkeypatch):
    def forbidden():
        pytest.fail("unsupported implementation must not touch source objects")
    monkeypatch.setattr("cube_web.services.ray_quality_compute.quality_object_reader", forbidden)
    with pytest.raises(RuntimeError, match="rule snapshot"):
        evaluate_readability_on_ray(
            LocalRay(), run_id="run", dataset_id="dataset", output_version="version", rule_version="9.9.9",
            data_type="optical", scoped_rows=[{"dataset_id": "dataset", "output_version": "version", "source_asset_id": "asset"}],
            worker_resource="wk", granted_slots=1,
            lease_alive=lambda: True, timeout_seconds=2,
        )


def test_read_only_cancel_does_not_submit_replacements_after_lease_loss():
    class LoseLease(LocalRay):
        def wait(self, refs, *, num_returns, timeout):
            self.lost = True
            return super().wait(refs, num_returns=num_returns, timeout=timeout)

    ray = LoseLease()
    ray.lost = False
    with pytest.raises(RayWorkAbandoned):
        run_read_only_shards(
            ray, int, [1, 2, 3, 4], worker_resource="wk", granted_slots=2,
            lease_alive=lambda: not ray.lost, timeout_seconds=1,
        )
    assert ray.sent == [1, 2]
    assert sorted(ray.cancelled) == [0, 1]

def test_stale_asset_rows_do_not_reach_ray():
    ray = LocalRay()
    with pytest.raises(ValueError, match="outside the selected"):
        evaluate_readability_on_ray(
            ray, run_id="run", dataset_id="dataset", output_version="current", rule_version="1.0.0",
            data_type="optical", scoped_rows=[{"dataset_id": "dataset", "output_version": "stale"}],
            worker_resource="wk", granted_slots=1, lease_alive=lambda: True, timeout_seconds=1,
        )
    assert ray.sent == []

@pytest.mark.parametrize("uri", [
    "s3://user:password@cube/file.tif",
    "s3://cube/file.tif?X-Amz-Signature=example",
    "s3://cube/file.tif#other",
    "https://example.invalid/file.tif",
])
def test_quality_does_not_send_credential_bearing_or_out_of_contract_uri(uri):
    ray = LocalRay()
    with pytest.raises(ValueError, match="not eligible for remote transfer"):
        evaluate_readability_on_ray(
            ray, run_id="run", dataset_id="dataset", output_version="version", rule_version="1.0.0",
            data_type="optical", scoped_rows=[{
                "dataset_id": "dataset", "output_version": "version", "source_asset_id": "asset", "cog_uri": uri,
            }],
            worker_resource="wk", granted_slots=1, lease_alive=lambda: True, timeout_seconds=1,
        )
    assert ray.sent == []


def test_quality_byte_envelope_is_checked_before_any_ray_calls(monkeypatch):
    monkeypatch.setattr("cube_web.services.ray_quality_compute._MAX_SHARD_BYTES", 80)
    ray = LocalRay()
    with pytest.raises(ValueError, match="shard exceeds"):
        evaluate_readability_on_ray(
            ray, run_id="run", dataset_id="dataset", output_version="version", rule_version="1.0.0",
            data_type="optical", scoped_rows=[{
                "dataset_id": "dataset", "output_version": "version", "source_asset_id": "asset",
                "cog_uri": "s3://cube/" + "x" * 100 + ".tif",
            }],
            worker_resource="wk", granted_slots=1, lease_alive=lambda: True, timeout_seconds=1,
        )
    assert ray.sent == []


def test_empty_read_only_snapshot_does_not_bypass_lease_check():
    with pytest.raises(RayWorkAbandoned):
        run_read_only_shards(
            LocalRay(), int, [], worker_resource="wk", granted_slots=1,
            lease_alive=lambda: False, timeout_seconds=1,
        )
