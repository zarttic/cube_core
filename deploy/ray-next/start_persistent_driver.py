#!/usr/bin/env python3
"""Submit and verify the long-lived partition Ray Job driver on cube-ray-next."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
for relative in ("cube_encoder", "cube_split", "cube_web", ""):
    path = str((PROJECT_ROOT / relative).resolve()) if relative else str(PROJECT_ROOT.resolve())
    if path not in sys.path:
        sys.path.insert(0, path)

import requests  # noqa: E402

from cube_split import runtime_config  # noqa: E402
from cube_split.jobs.ray_logical_partition_job import _ray_runtime_env_from_env  # noqa: E402

ENV_FILE = PROJECT_ROOT / ".cube_web.env"
STATE_DIR = Path("/home/cubedep/deploy/ray-next/state")
TOKEN_PATH = STATE_DIR / "bearer-token"
CA_PATH = STATE_DIR / "ca.crt"
JOB_PREFIX = "cube-persistent-driver-"
SKIP_ENV_KEYS = {
    "CUBE_LOG_FILE",
    "CUBE_GROUP_RAY_ADDRESS",
    "CUBE_GROUP_RAY_CA_BUNDLE",
    "CUBE_GROUP_RAY_EXPECTED_SESSION",
    "CUBE_GROUP_RAY_INCARNATION_ID",
    "CUBE_WEB_POSTPROCESS_RAY_CA_BUNDLE",
    "CUBE_WEB_POSTPROCESS_RAY_EXPECTED_SESSION",
    "CUBE_WEB_POSTPROCESS_RAY_INCARNATION_ID",
    "CUBE_WEB_RAY_JOB_ADDRESS",
    "CUBE_WEB_RAY_PERSISTENT_DRIVER_URL",
    "CUBE_WEB_AUTH_CLIENT_SECRET",
    "CUBE_WEB_AUTH_JWT_SECRET_KEY",
    "CUBE_RAY_PERSISTENT_DRIVER_TOKEN",
    "RAY_AUTH_TOKEN_PATH",
    "REQUESTS_CA_BUNDLE",
    "SSL_CERT_FILE",
}


def _token() -> str:
    token = os.environ.get("CUBE_RAY_PERSISTENT_DRIVER_TOKEN", "").strip()
    if token:
        return token
    return TOKEN_PATH.read_text(encoding="ascii").strip()


def _environment() -> dict[str, str]:
    values = runtime_config.read_env_file(ENV_FILE)
    values.setdefault("CUBE_WEB_RAY_JOB_ADDRESS", "https://127.0.0.1:18445")
    return values


def _client(address: str, token: str):
    from ray.job_submission import JobSubmissionClient

    os.environ["REQUESTS_CA_BUNDLE"] = str(CA_PATH)
    os.environ["SSL_CERT_FILE"] = str(CA_PATH)
    return JobSubmissionClient(address, headers={"Authorization": f"Bearer {token}"})


def _runtime_env(token: str) -> dict:
    runtime_env = dict(_ray_runtime_env_from_env() or {})
    env_vars = dict(runtime_env.get("env_vars") or {})
    values = _environment()
    for key, value in values.items():
        if key.startswith("CUBE_") and key not in SKIP_ENV_KEYS:
            env_vars[key] = value
    env_vars.update({
        "CUBE_PROJECT_ROOT": ".",
        "PYTHONPATH": ".:./cube_encoder:./cube_split:./cube_web",
        "CUBE_SOURCE_CACHE_DIR": "/data/cube_split_source_cache",
        "CUBE_WEB_RAY_ADDRESS": "auto",
        "CUBE_WEB_PARTITION_EXECUTOR": "ray_job",
        "CUBE_WEB_RAY_JOB_DRIVER": "1",
        "CUBE_WEB_PG_POOL_SIZE": "24",
        "CUBE_RAY_PERSISTENT_DRIVER_TOKEN": token,
    })
    env_vars.pop("CUBE_WEB_DISPATCH_TASK_SLOTS", None)
    env_vars.pop("CUBE_WEB_DISPATCH_WORKER_RESOURCE", None)
    runtime_env["env_vars"] = env_vars
    excludes = list(runtime_env.get("excludes") or [])
    for pattern in (".cube_web.env", ".cube_web.env*"):
        if pattern not in excludes:
            excludes.append(pattern)
    runtime_env["excludes"] = excludes
    return runtime_env


def _head_pod_ip() -> str:
    env = dict(os.environ)
    env.setdefault("KUBECONFIG", "/home/cubedep/.kube/cube-kubeconfig")
    try:
        result = subprocess.run(
            [
                "kubectl", "-n", "cube", "get", "pod",
                "-l", "ray.io/cluster=cube-ray-next,ray.io/node-type=head",
                "-o", "jsonpath={.items[0].status.podIP}",
            ],
            env=env, capture_output=True, text=True, timeout=15, check=False,
        )
        ip = result.stdout.strip()
        if ip:
            return ip
    except Exception:
        pass
    return "10.42.1.80"


def _health(host: str, port: int, token: str):
    try:
        response = requests.get(
            f"http://{host}:{port}/healthz",
            headers={"Authorization": f"Bearer {token}"},
            timeout=3,
        )
    except requests.RequestException:
        return None
    if response.status_code != 200:
        return None
    try:
        payload = response.json()
    except ValueError:
        return None
    return payload if isinstance(payload, dict) else None


def _stop_old_jobs(client, wait_seconds: float = 30.0) -> None:
    from ray.job_submission import JobStatus

    active = {JobStatus.PENDING, JobStatus.RUNNING}
    try:
        jobs = list(client.list_jobs())
    except Exception as exc:
        print(f"warning: unable to list existing Ray jobs: {type(exc).__name__}", file=sys.stderr)
        return
    stop_ids = [
        job.submission_id for job in jobs
        if str(job.submission_id).startswith(JOB_PREFIX) and job.status in active
    ]
    for submission_id in stop_ids:
        print(f"stopping old driver job {submission_id}")
        try:
            client.stop_job(submission_id)
        except Exception as exc:
            print(f"warning: stop {submission_id} failed: {type(exc).__name__}", file=sys.stderr)
    deadline = time.monotonic() + wait_seconds
    remaining = set(stop_ids)
    while remaining and time.monotonic() < deadline:
        still_active = set()
        for submission_id in list(remaining):
            try:
                if client.get_job_status(submission_id) in active:
                    still_active.add(submission_id)
            except Exception:
                pass
        remaining = still_active
        if remaining:
            time.sleep(0.5)
    if remaining:
        print(f"warning: old driver jobs still active: {sorted(remaining)}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18446)
    parser.add_argument("--min-warmed", type=int, default=12)
    parser.add_argument("--timeout", type=float, default=180.0)
    args = parser.parse_args(argv)

    token = _token()
    values = _environment()
    address = values.get("CUBE_WEB_RAY_JOB_ADDRESS") or "https://127.0.0.1:18445"
    client = _client(address, token)
    _stop_old_jobs(client)

    job_id = f"{JOB_PREFIX}{time.strftime('%Y%m%d%H%M%S')}"
    runtime_env = _runtime_env(token)
    submitted = client.submit_job(
        entrypoint=f"python3.11 -m cube_web.jobs.persistent_driver_server --port {args.port}",
        submission_id=job_id,
        runtime_env=runtime_env,
        metadata={"cube_job_kind": "persistent_driver"},
        entrypoint_num_cpus=0,
    )
    print(f"submitted {submitted}")
    host = _head_pod_ip()
    deadline = time.monotonic() + args.timeout
    last_log = 0.0
    while time.monotonic() < deadline:
        payload = _health(host, args.port, token)
        if payload is not None:
            warmed = int(payload.get("warmed_workers") or 0)
            if payload.get("ok") is True and warmed >= args.min_warmed:
                print(f"healthy on http://{host}:{args.port}: {json.dumps(payload, ensure_ascii=False)}")
                print(f"driver job: {submitted}")
                return 0
        if time.monotonic() - last_log >= 10:
            last_log = time.monotonic()
            try:
                status = client.get_job_status(job_id)
            except Exception as exc:
                status = f"<{type(exc).__name__}>"
            print(f"waiting for driver health: job_status={status} last={payload}")
            if str(status).endswith(("FAILED", "STOPPED")):
                break
        time.sleep(2)
    print("driver did not become healthy; recent logs:", file=sys.stderr)
    try:
        print(client.get_job_logs(job_id), file=sys.stderr)
    except Exception as exc:
        print(f"unable to fetch logs: {exc}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
