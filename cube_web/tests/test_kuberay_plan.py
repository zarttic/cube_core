import json
import subprocess
import sys
from pathlib import Path

import pytest

from cube_web.acceptance.kuberay_plan import PlanError, plan_worker_range


def snapshot():
    return {
        "apiVersion": "ray.io/v1", "kind": "RayCluster",
        "metadata": {"namespace": "qa-isolated", "name": "cube", "uid": "current", "resourceVersion": "42"},
        "spec": {
            "enableInTreeAutoscaling": True, "autoscalerOptions": {"version": "v2"},
            "workerGroupSpecs": [{
                "groupName": "compute", "minReplicas": 6, "maxReplicas": 6, "replicas": 6,
                "rayStartParams": {"num-cpus": "1", "resources": json.dumps(json.dumps({"cube_worker": 1}))},
                "template": {"spec": {"containers": [{
                    "resources": {"requests": {"cpu": "1000m", "memory": "2Gi"}, "limits": {
                        "cpu": "2", "memory": "3Gi",
                    }},
                }]}},
            }],
        },
    }


def plan(obj, **override):
    params = {
        "namespace": "qa-isolated", "name": "cube", "group": "compute", "minimum": 2, "maximum": 16,
        "idle_seconds": 180, "approved_group_pod_limit": 16, "required_resources": ("cube_worker",),
    }
    params.update(override)
    return plan_worker_range(obj, **params)


def test_plan_guards_resource_identity_and_patches_only_range_and_idle():
    obj = snapshot()
    result = plan(obj)
    assert obj["spec"]["workerGroupSpecs"][0]["maxReplicas"] == 6
    assert result["previous"] == {"minReplicas": 6, "maxReplicas": 6, "idleTimeoutSeconds": None}
    assert result["patch"][:3] == [
        {"op": "test", "path": "/metadata/resourceVersion", "value": "42"},
        {"op": "test", "path": "/metadata/uid", "value": "current"},
        {"op": "test", "path": "/spec/workerGroupSpecs/0/groupName", "value": "compute"},
    ]
    assert {row["path"].rsplit("/", 1)[-1]: row["value"] for row in result["patch"][3:]} == {
        "minReplicas": 2, "maxReplicas": 16, "idleTimeoutSeconds": 180,
    }
    assert "physical_capacity" in result["metrics_not_verified"]


@pytest.mark.parametrize("override", [
    {"namespace": "another"}, {"maximum": 20}, {"maximum": 4}, {"maximum": 2},
    {"idle_seconds": 0}, {"required_resources": ("missing",)}, {"minimum": True},
])
def test_does_not_generate_an_unsafe_or_mismatched_plan(override):
    with pytest.raises(PlanError):
        plan(snapshot(), **override)


def test_requires_v2_and_coherent_pod_settings():
    data = snapshot()
    data["spec"]["autoscalerOptions"]["version"] = "v1"
    with pytest.raises(PlanError, match="Autoscaler v2"):
        plan(data)
    data = snapshot()
    data["spec"]["workerGroupSpecs"][0]["rayStartParams"]["num-cpus"] = "2"
    with pytest.raises(PlanError, match="CPU request"):
        plan(data)
    data = snapshot()
    data["spec"]["workerGroupSpecs"][0]["numOfHosts"] = 2
    with pytest.raises(PlanError, match="multi-host"):
        plan(data)


def test_cli_only_reads_snapshot_and_outputs_patch(tmp_path):
    src = tmp_path / "snapshot.json"
    src.write_text(json.dumps(snapshot()), encoding="utf-8")
    script = Path(__file__).resolve().parents[1] / "scripts" / "plan_kuberay_worker_range.py"
    command = [
        sys.executable, str(script), str(src), "--namespace", "qa-isolated", "--name", "cube", "--group", "compute",
        "--minimum", "2", "--maximum", "16", "--idle-seconds", "180", "--approved-group-pod-limit", "16",
        "--require-resource", "cube_worker", "--patch-only",
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    assert isinstance(json.loads(result.stdout), list)
    assert json.loads(src.read_text(encoding="utf-8"))["metadata"]["resourceVersion"] == "42"


def test_top_level_resources_and_invalid_legacy_label_encoding_are_rejected():
    data = snapshot()
    data["spec"]["workerGroupSpecs"][0]["resources"] = {"CPU": "8", "different_label": "1"}
    with pytest.raises(PlanError, match="override"):
        plan(data)
    for value in ({"cube_worker": 1}, json.dumps({"cube_worker": 1}), json.dumps(json.dumps({"cube_worker": 1.5}))):
        data = snapshot()
        data["spec"]["workerGroupSpecs"][0]["rayStartParams"]["resources"] = value
        with pytest.raises(PlanError, match="JSON object|integer"):
            plan(data)


def test_supported_legacy_snapshot_matches_ray_255_resource_resolution():
    from ray.autoscaler._private.kuberay.autoscaling_config import _get_ray_resources_from_group_spec

    data = snapshot()
    actual = _get_ray_resources_from_group_spec(data["spec"]["workerGroupSpecs"][0], is_head=False)
    report = plan(data)
    assert str(actual["CPU"]) == report["worker_cpu"]["ray"]
    assert actual["cube_worker"] == 1
    assert actual["memory"] == 3 * 1024**3


@pytest.mark.parametrize("key", ["CPU", "GPU", "memory", "object_store_memory"])
def test_legacy_custom_labels_cannot_shadow_standard_ray_resources(key):
    data = snapshot()
    raw = data["spec"]["workerGroupSpecs"][0]["rayStartParams"]
    raw["resources"] = json.dumps(json.dumps({"cube_worker": 1, key: 8}))
    with pytest.raises(PlanError, match="shadow"):
        plan(data)
