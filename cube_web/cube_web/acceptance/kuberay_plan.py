"""Build a checked JSON patch for an isolated RayCluster; never apply it."""

from __future__ import annotations

import json
import re
from decimal import Decimal, InvalidOperation
from typing import Any


class PlanError(ValueError):
    pass


def _nonnegative(value: Any, field: str) -> int:
    if type(value) is not int or value < 0:
        raise PlanError(f"{field} must be a nonnegative integer")
    return value


def _object(value: Any, field: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise PlanError(f"{field} must be an object")
    return value


def _cpu(value: Any) -> Decimal:
    try:
        text = str(value)
        amount = Decimal(text[:-1]) / 1000 if text.endswith("m") else Decimal(text)
    except (InvalidOperation, ValueError, OverflowError) as exc:
        raise PlanError("invalid CPU quantity") from exc
    if not amount.is_finite() or amount <= 0:
        raise PlanError("CPU quantity must be positive and finite")
    return amount


def _legacy_resources(value: Any) -> dict[str, int]:
    # Match the Ray 2.55 KubeRay resolver for the project's legacy format:
    # the value is a JSON string containing an escaped JSON resource object.
    if not isinstance(value, str) or not (value.startswith('"') and value.endswith('"')):
        raise PlanError("rayStartParams.resources must be a quoted, escaped JSON object")
    try:
        decoded = json.loads(value[1:-1].replace(chr(92), ""))
    except json.JSONDecodeError as exc:
        raise PlanError("rayStartParams.resources is not valid escaped JSON") from exc
    values = _object(decoded, "rayStartParams.resources")
    if {"CPU", "GPU", "memory", "object_store_memory"} & values.keys():
        raise PlanError("legacy custom resources cannot shadow standard Ray resources")
    if any(type(number) is not int or number < 0 for number in values.values()):
        raise PlanError("legacy Ray custom resources must be nonnegative integers")
    return values


def _memory(value: Any) -> Decimal:
    text = str(value)
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([KMGTPE]i|[kMGTPE])?", text)
    if match is None:
        raise PlanError("Worker memory needs an explicit standard byte quantity")
    count, suffix = match.groups()
    factor = 1
    if suffix:
        power = "KMGTPE".index(suffix[0].upper()) + 1
        factor = (1024 if suffix.endswith("i") else 1000) ** power
    amount = Decimal(count) * factor
    if amount <= 0:
        raise PlanError("Worker memory must be positive")
    return amount


def plan_worker_range(
    manifest: Any,
    *,
    namespace: str,
    name: str,
    group: str,
    minimum: int,
    maximum: int,
    idle_seconds: int,
    approved_group_pod_limit: int,
    required_resources: tuple[str, ...],
) -> dict[str, Any]:
    live = _object(manifest, "RayCluster")
    if live.get("kind") != "RayCluster" or live.get("apiVersion") != "ray.io/v1":
        raise PlanError("expected one ray.io/v1 RayCluster snapshot")
    metadata = _object(live.get("metadata"), "metadata")
    if not namespace or not name or metadata.get("namespace") != namespace or metadata.get("name") != name:
        raise PlanError("RayCluster namespace/name does not match the explicit target")
    uid, version = metadata.get("uid"), metadata.get("resourceVersion")
    if not isinstance(uid, str) or not uid or not isinstance(version, str) or not version:
        raise PlanError("a live snapshot with UID and resourceVersion is required")
    spec = _object(live.get("spec"), "spec")
    autoscaler = _object(spec.get("autoscalerOptions"), "autoscalerOptions")
    if spec.get("enableInTreeAutoscaling") is not True or autoscaler.get("version") != "v2":
        raise PlanError("isolated cluster must already have Autoscaler v2 explicitly configured")
    groups = spec.get("workerGroupSpecs")
    if not isinstance(groups, list) or not all(isinstance(x, dict) for x in groups):
        raise PlanError("workerGroupSpecs must be an object list")
    matches = [i for i, item in enumerate(groups) if item.get("groupName") == group]
    if not group or len(matches) != 1:
        raise PlanError("requested Worker group must exist exactly once")
    i = matches[0]
    worker = groups[i]
    minimum = _nonnegative(minimum, "minReplicas")
    maximum = _nonnegative(maximum, "maxReplicas")
    approved = _nonnegative(approved_group_pod_limit, "approved group pod limit")
    if not minimum < maximum <= approved:
        raise PlanError("expected minReplicas < maxReplicas <= approved group Pod limit")
    replicas = _nonnegative(worker.get("replicas"), "current replicas")
    if replicas > maximum:
        raise PlanError("requested maxReplicas is below current desired replicas; review downscale separately")
    if _nonnegative(idle_seconds, "idleTimeoutSeconds") == 0:
        raise PlanError("idle timeout must be positive")
    if _nonnegative(worker.get("numOfHosts", 1), "numOfHosts") != 1:
        raise PlanError("multi-host Worker groups require a separate Pod capacity plan")
    if worker.get("resources") not in (None, {}):
        raise PlanError("top-level Worker resources override rayStartParams; this legacy planner will not guess")
    params = _object(worker.get("rayStartParams"), "rayStartParams")
    raw_cpu = params.get("num-cpus")
    if not isinstance(raw_cpu, str) or not re.fullmatch(r"[1-9][0-9]*", raw_cpu):
        raise PlanError("rayStartParams.num-cpus must be a positive integer string")
    ray_cpu = Decimal(raw_cpu)
    labels = _legacy_resources(params.get("resources", json.dumps("{}")))
    if any(labels.get(label, 0) <= 0 for label in required_resources):
        raise PlanError("the Worker group does not advertise all required Ray resources")
    pod = _object(_object(worker.get("template"), "template").get("spec"), "Worker Pod spec")
    containers = pod.get("containers")
    if not isinstance(containers, list) or not containers:
        raise PlanError("Worker container is missing from Pod spec")
    container = _object(containers[0], "Worker container")
    resources = _object(container.get("resources"), "Worker container resources")
    requests = _object(resources.get("requests"), "Worker requests")
    limits = _object(resources.get("limits"), "Worker limits")
    requested_cpu, allowed_cpu = _cpu(requests.get("cpu")), _cpu(limits.get("cpu"))
    if ray_cpu > requested_cpu or requested_cpu > allowed_cpu:
        raise PlanError("expected Ray CPUs <= Kubernetes CPU request <= CPU limit")
    if _memory(requests.get("memory")) > _memory(limits.get("memory")):
        raise PlanError("Worker memory request cannot exceed its limit")

    prefix = f"/spec/workerGroupSpecs/{i}"
    patch: list[dict[str, Any]] = [
        {"op": "test", "path": "/metadata/resourceVersion", "value": version},
        {"op": "test", "path": "/metadata/uid", "value": uid},
        {"op": "test", "path": f"{prefix}/groupName", "value": group},
    ]
    for field, value in [("minReplicas", minimum), ("maxReplicas", maximum), ("idleTimeoutSeconds", idle_seconds)]:
        if field not in worker or worker[field] != value:
            # JSON Patch add replaces existing object members and creates missing ones.
            patch.append({"op": "add", "path": f"{prefix}/{field}", "value": value})
    return {
        "target": {"namespace": namespace, "name": name, "worker_group": group},
        "previous": {key: worker.get(key) for key in ("minReplicas", "maxReplicas", "idleTimeoutSeconds")},
        "requested": {"minReplicas": minimum, "maxReplicas": maximum, "idleTimeoutSeconds": idle_seconds},
        "worker_cpu": {"ray": str(ray_cpu), "requested": str(requested_cpu), "limit": str(allowed_cpu)},
        "worker_memory": {"requested": requests["memory"], "limit": limits["memory"]},
        "metrics_not_verified": ["physical_capacity", "quota_and_placement", "observed_autoscaling"],
        "patch": patch,
    }
