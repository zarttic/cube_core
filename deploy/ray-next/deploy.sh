#!/usr/bin/env bash
set -euo pipefail

# Apply cube-ray-next (namespace cube), its private TLS/auth Jobs entry, and a
# loopback-only port-forward on this host. Does not modify/restart cube-ray.
#
# Required:
#   IMAGE        exact cube-ray-next runtime image reference to render/deploy
# Optional:
#   KUBECONFIG   default: $HOME/.kube/cube-kubeconfig
#   LOCAL_PORT   loopback port for the ClusterIP Service forward (default 18443)
#   EXTRA_SAN    comma-separated additional certificate SANs
#   STATE_DIR    default: ./state beside this script
#   BUILD_REVISION optional text recorded in state/build-revision.txt
#   ROTATE_IDENTITY=1 regenerate bearer token + incarnation id (new head instance)
#   MICROBATCH_DRIVER_ENV_FILE protected env file for head + microbatch-workers
#   MICROBATCH_CA_FILE CA cert mounted at /etc/cube-mb53/ca.crt
#   CLEAN_TEST_PROFILE=1 remove microbatch profile/CA mounts + test secrets
#                     (renders the base clean workers-only RayCluster)
#   ALLOW_POD_ROLLOUT=1 required for spec changes while pods exist; deletes
#                     only this RayCluster's pods so KubeRay v1.2.2 recreates them
: "${IMAGE:?set IMAGE to the cube-ray-next runtime image reference}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/cube-kubeconfig}"
NAMESPACE="${NAMESPACE:-cube}"
CLUSTER="${CLUSTER:-cube-ray-next}"
LOCAL_PORT="${LOCAL_PORT:-18443}"
STATE_DIR="${STATE_DIR:-$SCRIPT_DIR/state}"
EXTRA_SAN="${EXTRA_SAN:-}"
SERVICE_NAME="cube-ray-next-jobs-proxy"
SERVICE_DNS="${SERVICE_NAME}.${NAMESPACE}.svc.cluster.local"

case "$LOCAL_PORT" in
  ''|*[!0-9]*) echo "LOCAL_PORT must be a number" >&2; exit 2 ;;
esac
if [ -n "${MICROBATCH_DRIVER_ENV_FILE:-}" ]; then
  [ -r "$MICROBATCH_DRIVER_ENV_FILE" ] || { echo "MICROBATCH_DRIVER_ENV_FILE is not readable" >&2; exit 2; }
  [ -r "${MICROBATCH_CA_FILE:-}" ] || { echo "MICROBATCH_CA_FILE is required with MICROBATCH_DRIVER_ENV_FILE" >&2; exit 2; }
fi
mkdir -p "$STATE_DIR"
chmod 700 "$STATE_DIR"
MB_ENV_HASH="none"

kubectl apply -f "$SCRIPT_DIR/rbac.yaml"

if [ "${CLEAN_TEST_PROFILE:-0}" = "1" ]; then
  # Remove test-only credentials/config from the permanent cluster while
  # rolling head back to the clean template.
  kubectl -n "$NAMESPACE" delete secret cube-ray-next-microbatch-env cube-ray-next-microbatch-ca --ignore-not-found
  kubectl -n "$NAMESPACE" delete configmap cube-ray-next-jobs-ca --ignore-not-found
  kubectl -n "$NAMESPACE" delete configmap cube-postprocess-source-env --ignore-not-found
  kubectl -n "$NAMESPACE" delete secret cube-postprocess-source-ca --ignore-not-found
fi

# Generate/reuse the private CA; reissue the server cert when its SANs change.
if [ ! -s "$STATE_DIR/ca.crt" ] || [ ! -s "$STATE_DIR/ca.key" ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 825 \
    -subj "/CN=cube-ray-next-jobs-ca" \
    -keyout "$STATE_DIR/ca.key" -out "$STATE_DIR/ca.crt" >/dev/null 2>&1
fi
if [ ! -s "$STATE_DIR/server.crt" ] || [ ! -s "$STATE_DIR/server.key" ] || \
   ! openssl x509 -in "$STATE_DIR/server.crt" -noout -ext subjectAltName 2>/dev/null | grep -q "DNS:${SERVICE_DNS}"; then
  rm -f "$STATE_DIR/server.crt" "$STATE_DIR/server.key" "$STATE_DIR/server.csr"
  openssl req -newkey rsa:2048 -nodes -subj "/CN=cube-ray-next-jobs" \
    -keyout "$STATE_DIR/server.key" -out "$STATE_DIR/server.csr" >/dev/null 2>&1
  SAN="IP:127.0.0.1,DNS:localhost,DNS:${SERVICE_DNS},DNS:${SERVICE_NAME}"
  if [ -n "$EXTRA_SAN" ]; then
    SAN="$SAN,$EXTRA_SAN"
  fi
  cat > "$STATE_DIR/server.cnf" <<EOF
subjectAltName=${SAN}
extendedKeyUsage=serverAuth
EOF
  openssl x509 -req -in "$STATE_DIR/server.csr" -CA "$STATE_DIR/ca.crt" -CAkey "$STATE_DIR/ca.key" \
    -CAcreateserial -days 825 -out "$STATE_DIR/server.crt" -extfile "$STATE_DIR/server.cnf" >/dev/null 2>&1
  rm -f "$STATE_DIR/server.csr" "$STATE_DIR/server.cnf"
fi
chmod 600 "$STATE_DIR/ca.crt" "$STATE_DIR/ca.key" "$STATE_DIR/server.key"
chmod 644 "$STATE_DIR/server.crt"

if [ "${ROTATE_IDENTITY:-0}" = "1" ]; then
  rm -f "$STATE_DIR/bearer-token" "$STATE_DIR/incarnation-id"
fi
if [ ! -s "$STATE_DIR/bearer-token" ]; then
  openssl rand -hex 48 > "$STATE_DIR/bearer-token"
  chmod 600 "$STATE_DIR/bearer-token"
fi
if [ ! -s "$STATE_DIR/incarnation-id" ]; then
  openssl rand -hex 32 > "$STATE_DIR/incarnation-id"
  chmod 600 "$STATE_DIR/incarnation-id"
fi
INCARNATION_ID="$(tr -d '[:space:]' < "$STATE_DIR/incarnation-id")"
if ! [[ "$INCARNATION_ID" =~ ^[0-9a-f]{64}$ ]]; then
  echo "incarnation id is not a 64-character lowercase hex digest" >&2
  exit 1
fi

# Prepare CA/config/secrets BEFORE applying the RayCluster template so the new
# head pod starts with the injected protected environment on its first boot.
if [ "${CLEAN_TEST_PROFILE:-0}" != "1" ]; then
  kubectl -n "$NAMESPACE" create configmap cube-ray-next-jobs-ca \
    --from-file=ca.crt="$STATE_DIR/ca.crt" \
    --dry-run=client -o yaml | kubectl apply -f -
fi
kubectl -n "$NAMESPACE" create secret generic cube-ray-next-proxy-tls \
  --from-file=tls.crt="$STATE_DIR/server.crt" \
  --from-file=tls.key="$STATE_DIR/server.key" \
  --from-file=ca.crt="$STATE_DIR/ca.crt" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$NAMESPACE" create secret generic cube-ray-next-proxy-auth \
  --from-file=bearer-token="$STATE_DIR/bearer-token" \
  --dry-run=client -o yaml | kubectl apply -f -

if [ "${CLEAN_TEST_PROFILE:-0}" != "1" ] && [ -n "${MICROBATCH_DRIVER_ENV_FILE:-}" ]; then
  kubectl -n "$NAMESPACE" create secret generic cube-ray-next-microbatch-ca \
    --from-file=ca.crt="$MICROBATCH_CA_FILE" \
    --dry-run=client -o yaml | kubectl apply -f -
  TMP_MB_ENV="$(mktemp)"
  chmod 600 "$TMP_MB_ENV"
  grep -v -E '^(CUBE_GROUP_SOURCE_MINIO_CA_BUNDLE|SSL_CERT_FILE|CUBE_GROUP_RAY_ADDRESS|CUBE_GROUP_RAY_EXPECTED_SESSION|CUBE_GROUP_RAY_INCARNATION_ID|CUBE_GROUP_RAY_BEARER_TOKEN|CUBE_GROUP_RAY_CA_BUNDLE)=' \
    "$MICROBATCH_DRIVER_ENV_FILE" > "$TMP_MB_ENV" || true
  TOKEN="$(tr -d '[:space:]' < "$STATE_DIR/bearer-token")"
  cat >> "$TMP_MB_ENV" <<EOF
CUBE_GROUP_SOURCE_MINIO_CA_BUNDLE=/etc/cube-mb53/ca.crt
SSL_CERT_FILE=/etc/cube-mb53/ca.crt
CUBE_GROUP_RAY_ADDRESS=https://${SERVICE_DNS}:8443
CUBE_GROUP_RAY_INCARNATION_ID=${INCARNATION_ID}
CUBE_GROUP_RAY_BEARER_TOKEN=${TOKEN}
CUBE_GROUP_RAY_CA_BUNDLE=/etc/cube-ray-next/ca.crt
EOF
  # Note: CUBE_GROUP_RAY_EXPECTED_SESSION is pinned per job by the group
  # transport runtime_env, so it is not needed in the pod env before the head
  # session exists. Do not store a stale session in the secret.
  MB_ENV_HASH="$(sha256sum "$TMP_MB_ENV" | awk '{print $1}')"
  kubectl -n "$NAMESPACE" create secret generic cube-ray-next-microbatch-env \
    --from-env-file="$TMP_MB_ENV" \
    --dry-run=client -o yaml | kubectl apply -f -
  rm -f "$TMP_MB_ENV"
  unset TOKEN
fi

# Render the RayCluster from the tracked template using the required image.
TMP_RAYCLUSTER="$(mktemp)"
TMP_PROXY="$(mktemp)"
trap 'rm -f "$TMP_RAYCLUSTER" "$TMP_PROXY"' EXIT
if [ "${CLEAN_TEST_PROFILE:-0}" = "1" ]; then
  sed -e '/# BEGIN MICROBATCH PROFILE/,/# END MICROBATCH PROFILE/d' \
    -e "s|__IMAGE__|$IMAGE|g" \
    -e "s|__MICROBATCH_ENV_HASH__|$MB_ENV_HASH|g" "$SCRIPT_DIR/raycluster.yaml" > "$TMP_RAYCLUSTER"
else
  sed -e "s|__IMAGE__|$IMAGE|g" \
    -e "s|__MICROBATCH_ENV_HASH__|$MB_ENV_HASH|g" "$SCRIPT_DIR/raycluster.yaml" > "$TMP_RAYCLUSTER"
fi
if grep -q '__IMAGE__\|__MICROBATCH_ENV_HASH__' "$TMP_RAYCLUSTER"; then
  echo "unrendered __IMAGE__ in RayCluster template" >&2
  exit 1
fi

OLD_HEAD_UID="$(kubectl -n "$NAMESPACE" get pods \
  -l "ray.io/cluster=$CLUSTER,ray.io/node-type=head" \
  -o jsonpath='{.items[0].metadata.uid}' 2>/dev/null || true)"
BEFORE_SPEC_HASH="$(kubectl -n "$NAMESPACE" get raycluster "$CLUSTER" \
  -o jsonpath='{.spec}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
kubectl apply -f "$TMP_RAYCLUSTER" >/dev/null
AFTER_SPEC_HASH="$(kubectl -n "$NAMESPACE" get raycluster "$CLUSTER" \
  -o jsonpath='{.spec}' | sha256sum | awk '{print $1}')"
SPEC_CHANGED=0
if [ -z "$BEFORE_SPEC_HASH" ] || [ "$BEFORE_SPEC_HASH" != "$AFTER_SPEC_HASH" ]; then
  SPEC_CHANGED=1
fi
# KubeRay v1.2.2 keeps Running pods even after their templates change. Never
# report success against stale pods: require an explicit rollout approval.
if [ "$SPEC_CHANGED" = "1" ] && [ -n "$OLD_HEAD_UID" ]; then
  if [ "${ALLOW_POD_ROLLOUT:-0}" = "1" ]; then
    kubectl -n "$NAMESPACE" delete pods -l "ray.io/cluster=$CLUSTER" --wait=false >/dev/null
  else
    echo "RayCluster spec changed while cube-ray-next pods exist; KubeRay v1.2.2 does not roll pods automatically. Drain jobs and rerun with ALLOW_POD_ROLLOUT=1." >&2
    exit 1
  fi
fi

# Wait for the head pod to become Ready (KubeRay head + injected autoscaler).
HEAD_POD=""
for _ in $(seq 1 150); do
  for NAME in $(kubectl -n "$NAMESPACE" get pods \
    -l "ray.io/cluster=$CLUSTER,ray.io/node-type=head" \
    -o jsonpath='{range .items[*]}{.metadata.name} {end}' 2>/dev/null || true); do
    POD_UID="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
    if [ "$SPEC_CHANGED" = "1" ] && [ -n "$OLD_HEAD_UID" ] && [ "$POD_UID" = "$OLD_HEAD_UID" ]; then
      continue
    fi
    DELETING="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null || true)"
    POD_IMAGE="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{.spec.containers[?(@.name=="ray-head")].image}' 2>/dev/null || true)"
    PHASE="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    READY="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{range .status.containerStatuses[*]}{.name}={.ready} {end}' 2>/dev/null || true)"
    if [ -z "$DELETING" ] && [ "$POD_IMAGE" = "$IMAGE" ] && [ "$PHASE" = "Running" ] && [[ "$READY" == *"ray-head=true"* ]]; then
      HEAD_POD="$NAME"
      break
    fi
  done
  if [ -n "$HEAD_POD" ]; then break; fi
  sleep 3
done
if [ -z "$HEAD_POD" ]; then
  echo "$CLUSTER head pod did not start" >&2
  kubectl -n "$NAMESPACE" get pods -l "ray.io/cluster=$CLUSTER" -o wide >&2 || true
  exit 1
fi

# Wait for the native Ray 2.55 Dashboard/Jobs /api/version endpoint.
SESSION=""
RAY_VERSION=""
for _ in $(seq 1 60); do
  OUT="$(kubectl -n "$NAMESPACE" exec "$HEAD_POD" -c ray-head -- python -c \
    'import json,urllib.request; d=json.load(urllib.request.urlopen("http://127.0.0.1:8265/api/version", timeout=3)); print(d.get("session_name","")+"\t"+d.get("ray_version",""))' 2>/dev/null || true)"
  if [ -n "$OUT" ]; then
    IFS=$'\t' read -r SESSION RAY_VERSION <<< "$OUT"
    if [[ "$RAY_VERSION" == 2.55.* ]] && [[ "$SESSION" == session_* ]]; then
      break
    fi
  fi
  sleep 3
done
if [[ -z "$SESSION" || "$RAY_VERSION" != 2.55.* ]]; then
  echo "$CLUSTER is not a live Ray 2.55 dashboard (session=$SESSION version=$RAY_VERSION)" >&2
  exit 1
fi

if [ "${CLEAN_TEST_PROFILE:-0}" = "1" ]; then
  WORKER_GROUPS="$(kubectl -n "$NAMESPACE" get raycluster "$CLUSTER" -o jsonpath='{range .spec.workerGroupSpecs[*]}{.groupName} {end}')"
  if [[ "$WORKER_GROUPS" == *"microbatch-workers"* ]]; then
    echo "clean profile still contains microbatch-workers group" >&2
    exit 1
  fi
  if kubectl -n "$NAMESPACE" get secret cube-ray-next-microbatch-env >/dev/null 2>&1; then
    echo "test microbatch secret still exists" >&2
    exit 1
  fi
  kubectl -n "$NAMESPACE" exec "$HEAD_POD" -c ray-head -- python - <<'PY'
import os
forbidden = ["CUBE_WEB_POSTGRES_DSN", "CUBE_WEB_MINIO_ACCESS_KEY", "CUBE_WEB_MINIO_SECRET_KEY",
             "CUBE_WEB_MICROBATCH_RUNNER", "CUBE_GROUP_RAY_BEARER_TOKEN",
             "CUBE_GROUP_SOURCE_MINIO_ACCESS_KEY", "CUBE_GROUP_SOURCE_MINIO_SECRET_KEY"]
present = [key for key in forbidden if os.environ.get(key)]
assert not present, f"head still has test profile env: {present}"
assert not os.path.exists("/etc/cube-mb53/ca.crt"), "test CA mount remains"
assert not os.path.exists("/etc/cube-ray-next/ca.crt"), "jobs CA mount remains"
print("CLEAN_PROFILE_OK")
PY
fi

# Render the ClusterIP proxy Deployment/Service using the same image.
CONFIG_HASH="$(cat "$STATE_DIR/server.crt" "$STATE_DIR/bearer-token" | sha256sum | awk '{print $1}')"
sed -e "s|__IMAGE__|$IMAGE|g" \
    -e "s|__EXPECTED_SESSION__|$SESSION|g" \
    -e "s|__CONFIG_HASH__|$CONFIG_HASH|g" \
    "$SCRIPT_DIR/ray-jobs-proxy.yaml" > "$TMP_PROXY"
if grep -q '__IMAGE__\|__EXPECTED_SESSION__\|__CONFIG_HASH__' "$TMP_PROXY"; then
  echo "unrendered proxy template placeholder" >&2
  exit 1
fi
kubectl apply -f "$TMP_PROXY" >/dev/null
kubectl -n "$NAMESPACE" rollout status deploy/cube-ray-next-jobs-proxy --timeout=180s
kubectl -n "$NAMESPACE" wait --for=condition=Ready pod \
  -l app=cube-ray-next-jobs-proxy --timeout=180s

# Supervise a loopback-only port-forward to the ClusterIP Service.
cat > "$STATE_DIR/port-forward.sh" <<EOF
#!/usr/bin/env bash
set -u
export KUBECONFIG="${KUBECONFIG}"
while true; do
  kubectl -n "${NAMESPACE}" port-forward --address 127.0.0.1 svc/${SERVICE_NAME} "${LOCAL_PORT}:8443"
  sleep 2
done
EOF
chmod 700 "$STATE_DIR/port-forward.sh"

healthy() {
  curl -sS --cacert "$STATE_DIR/ca.crt" -m 2 "https://127.0.0.1:${LOCAL_PORT}/healthz" >/dev/null 2>&1
}
if ! healthy; then
  if [ -f "$STATE_DIR/port-forward.pid" ]; then
    OLD_PID="$(cat "$STATE_DIR/port-forward.pid" 2>/dev/null || true)"
    if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
      kill "$OLD_PID" 2>/dev/null || true
      sleep 1
    fi
  fi
  setsid nohup bash "$STATE_DIR/port-forward.sh" >>"$STATE_DIR/port-forward.log" 2>&1 < /dev/null &
  echo $! > "$STATE_DIR/port-forward.pid"
  for _ in $(seq 1 30); do
    if healthy; then break; fi
    sleep 1
  done
fi
if ! healthy; then
  echo "loopback port-forward is not healthy on 127.0.0.1:${LOCAL_PORT}" >&2
  tail -20 "$STATE_DIR/port-forward.log" >&2 || true
  exit 1
fi

# Verify CA+token auth, pinned session and native Ray Jobs submission.
STATE_DIR="$STATE_DIR" ENDPOINT="https://127.0.0.1:${LOCAL_PORT}" \
SESSION="$SESSION" RAY_VERSION="$RAY_VERSION" python3 - <<'PY'
import json, os, pathlib, ssl, time, urllib.error, urllib.request
state = pathlib.Path(os.environ["STATE_DIR"])
base = os.environ["ENDPOINT"]
ctx = ssl.create_default_context(cafile=str(state / "ca.crt"))
token = (state / "bearer-token").read_text(encoding="ascii").strip()

def call(method, path, auth=None, payload=None):
    headers = {}
    if auth is not None:
        headers["Authorization"] = f"Bearer {auth}"
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, context=ctx, timeout=12) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()

status, _ = call("GET", "/api/version")
if status != 401:
    raise SystemExit(f"unauthenticated jobs API returned {status}, expected 401")
status, _ = call("GET", "/api/version", "wrong-" + token)
if status != 401:
    raise SystemExit(f"wrong-token jobs API returned {status}, expected 401")
status, body = call("GET", "/api/version", token)
if status != 200:
    raise SystemExit(f"authenticated jobs API returned {status}")
data = json.loads(body)
if data.get("session_name") != os.environ["SESSION"] or data.get("ray_version") != os.environ["RAY_VERSION"]:
    raise SystemExit(f"unexpected job API version payload: {data}")
if not str(data.get("ray_version", "")).startswith("2.55."):
    raise SystemExit("job API is not Ray 2.55")

submission_id = f"cube-ray-next-smoke-{time.time_ns()}"
payload = {
    "entrypoint": "python3.11 -c \"import ray; print('NATIVE_JOBS_OK', ray.__version__)\"",
    "submission_id": submission_id,
    "entrypoint_num_cpus": 0,
    "runtime_env": {"env_vars": {}},
    "metadata": {"cube_job_kind": "ray_next_smoke"},
}
status, body = call("POST", "/api/jobs/", token, payload)
if status != 200:
    raise SystemExit(f"authenticated Jobs submit returned {status}: {body[:300]!r}")
accepted = json.loads(body)
if accepted.get("submission_id") != submission_id:
    raise SystemExit("Jobs submit returned an unexpected submission id")
final = None
for _ in range(60):
    status, body = call("GET", f"/api/jobs/{submission_id}", token)
    if status == 200:
        final = json.loads(body).get("status")
        if final in {"SUCCEEDED", "FAILED", "STOPPED"}:
            break
    time.sleep(1)
if final != "SUCCEEDED":
    raise SystemExit(f"native Ray Jobs smoke job did not succeed: {final}")
if (state / "ca.crt").stat().st_mode & 0o077:
    raise SystemExit("CA bundle permissions are too broad")
print(f"TLS_AUTH_JOBS_OK {base} session={data['session_name']} ray_version={data['ray_version']}")
PY

# Verify packaging and imports inside the actual head pod.
kubectl -n "$NAMESPACE" exec -i "$HEAD_POD" -c ray-head -- python - <<'PY'
import importlib
import ray
mods = ["rasterio", "minio", "psycopg", "numpy", "pyproj", "shapely", "netCDF4", "fastapi", "uvicorn", "httpx", "mgrs",
        "grid_core", "cube_split", "cube_web", "cube_web.jobs.postprocess_readonly_job",
        "cube_web.jobs.partition_microbatch_job"]
versions = {"ray": ray.__version__}
for name in mods:
    module = importlib.import_module(name)
    versions[name] = getattr(module, "__version__", "ok")
assert ray.__version__ == "2.55.1", versions
print("PACKAGING_OK", versions)
PY

# Wait for the clean min=1 worker and verify SA, token isolation, packages.
WORKER_POD=""
for _ in $(seq 1 120); do
  for NAME in $(kubectl -n "$NAMESPACE" get pods \
    -l "ray.io/cluster=$CLUSTER,ray.io/node-type=worker,ray.io/group=workers" \
    -o jsonpath='{range .items[*]}{.metadata.name} {end}' 2>/dev/null || true); do
    DELETING="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null || true)"
    POD_IMAGE="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{.spec.containers[0].image}' 2>/dev/null || true)"
    PHASE="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    READY="$(kubectl -n "$NAMESPACE" get pod "$NAME" -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null || true)"
    if [ -z "$DELETING" ] && [ "$POD_IMAGE" = "$IMAGE" ] && [ "$PHASE" = "Running" ] && [ "$READY" = "true" ]; then
      WORKER_POD="$NAME"
      break
    fi
  done
  if [ -n "$WORKER_POD" ]; then break; fi
  sleep 3
done
if [ -z "$WORKER_POD" ]; then
  echo "$CLUSTER clean worker pod did not become Ready" >&2
  kubectl -n "$NAMESPACE" get pods -l "ray.io/cluster=$CLUSTER" -o wide >&2 || true
  exit 1
fi
WORKER_SA="$(kubectl -n "$NAMESPACE" get pod "$WORKER_POD" -o jsonpath='{.spec.serviceAccountName}')"
if [ "$WORKER_SA" != "cube-ray-next-worker" ]; then
  echo "worker pod uses unexpected ServiceAccount: $WORKER_SA" >&2
  exit 1
fi
kubectl -n "$NAMESPACE" exec "$WORKER_POD" -c ray-worker -- python - <<'PY'
import importlib, os
forbidden = ["POSTGRES_DSN", "DATABASE_URL", "PGPASSWORD", "CUBE_WEB_POSTGRES_DSN",
             "CUBE_WEB_MINIO_ACCESS_KEY", "CUBE_WEB_MINIO_SECRET_KEY", "CUBE_MINIO_ACCESS_KEY",
             "CUBE_MINIO_SECRET_KEY", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "MINIO_ROOT_USER",
             "MINIO_ROOT_PASSWORD", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
             "CUBE_POSTPROCESS_SOURCE_MINIO_ACCESS_KEY", "CUBE_POSTPROCESS_SOURCE_MINIO_SECRET_KEY"]
present = [key for key in forbidden if os.environ.get(key)]
assert not present, f"worker inherited long-lived credentials: {present}"
assert os.path.isdir("/var/run/secrets/cube-postprocess"), "projected token dir missing"
assert not os.path.exists("/var/run/secrets/kubernetes.io/serviceaccount/token"), \
    "worker must not mount the autoscaler/default ServiceAccount token"
assert not os.path.exists("/var/run/secrets/kubernetes.io/serviceaccount"), \
    "worker must not mount the default ServiceAccount secrets directory"
mods = ["ray", "rasterio", "minio", "psycopg", "numpy", "pyproj", "shapely", "netCDF4", "grid_core", "cube_split", "cube_web"]
for name in mods:
    importlib.import_module(name)
print("WORKER_ENV_CLEAN")
PY

# Wait until Ray reports the clean worker's logical slot resources.
for _ in $(seq 1 30); do
  STATUS="$(kubectl -n "$NAMESPACE" exec "$HEAD_POD" -c ray-head -- bash -lc 'RAY_ADDRESS=auto ray status 2>&1 || true')"
  if [[ "$STATUS" == *"cube_partition_worker"* && "$STATUS" == *"cube_partition_worker_large"* ]]; then
    break
  fi
  sleep 2
done
if [[ "$STATUS" != *"cube_partition_worker"* || "$STATUS" != *"cube_partition_worker_large"* ]]; then
  echo "Ray worker logical resources not visible in ray status" >&2
  echo "$STATUS" >&2
  exit 1
fi

if [ "${CLEAN_TEST_PROFILE:-0}" != "1" ] && [ -n "${MICROBATCH_DRIVER_ENV_FILE:-}" ]; then
  kubectl -n "$NAMESPACE" exec "$HEAD_POD" -c ray-head -- python - <<'PY'
import json, os, ssl, urllib.request
required = ["CUBE_WEB_POSTGRES_DSN", "CUBE_WEB_MINIO_ENDPOINT", "CUBE_WEB_MINIO_ACCESS_KEY",
            "CUBE_WEB_MICROBATCH_RUNNER", "CUBE_GROUP_RAY_ADDRESS", "CUBE_GROUP_RAY_INCARNATION_ID",
            "CUBE_GROUP_RAY_BEARER_TOKEN", "CUBE_GROUP_RAY_CA_BUNDLE", "CUBE_GROUP_SOURCE_MINIO_CA_BUNDLE"]
missing = [key for key in required if not os.environ.get(key)]
assert not missing, f"missing protected profile env: {missing}"
assert os.path.isfile("/etc/cube-mb53/ca.crt"), "microbatch CA missing"
assert os.path.isfile("/etc/cube-ray-next/ca.crt"), "jobs CA missing"
assert os.environ["CUBE_GROUP_RAY_CA_BUNDLE"] == "/etc/cube-ray-next/ca.crt"
address = os.environ["CUBE_GROUP_RAY_ADDRESS"].rstrip("/")
ctx = ssl.create_default_context(cafile="/etc/cube-ray-next/ca.crt")
req = urllib.request.Request(address + "/api/version",
                             headers={"Authorization": "Bearer " + os.environ["CUBE_GROUP_RAY_BEARER_TOKEN"]})
with urllib.request.urlopen(req, context=ctx, timeout=8) as response:
    data = json.loads(response.read())
assert str(data.get("ray_version", "")).startswith("2.55."), data
print("PROTECTED_PROFILE_OK", address, data.get("ray_version"))
PY
fi

cat > "$STATE_DIR/endpoint.env" <<EOF
RAY_CLUSTER_NAMESPACE=${NAMESPACE}
RAY_CLUSTER_NAME=${CLUSTER}
RAY_VERSION=${RAY_VERSION}
RAY_SESSION=${SESSION}
RAY_INCARNATION_ID=${INCARNATION_ID}
RAY_JOBS_ADDRESS=https://127.0.0.1:${LOCAL_PORT}
RAY_JOBS_CA_BUNDLE=${STATE_DIR}/ca.crt
RAY_JOBS_BEARER_TOKEN_FILE=${STATE_DIR}/bearer-token
RAY_JOBS_INCLUSTER_ADDRESS=https://${SERVICE_DNS}:8443
RAY_JOBS_INCLUSTER_CA_BUNDLE=/etc/cube-ray-next/ca.crt
CUBE_WEB_RAY_JOB_ADDRESS=https://127.0.0.1:${LOCAL_PORT}
CUBE_WEB_RAY_ADDRESS=auto
CUBE_GROUP_RAY_ADDRESS=https://127.0.0.1:${LOCAL_PORT}
CUBE_GROUP_RAY_EXPECTED_SESSION=${SESSION}
CUBE_GROUP_RAY_INCARNATION_ID=${INCARNATION_ID}
CUBE_GROUP_RAY_CA_BUNDLE=${STATE_DIR}/ca.crt
CUBE_GROUP_RAY_INCLUSTER_ADDRESS=https://${SERVICE_DNS}:8443
CUBE_GROUP_RAY_INCLUSTER_CA_BUNDLE=/etc/cube-ray-next/ca.crt
CUBE_WEB_POSTPROCESS_RAY_EXPECTED_SESSION=${SESSION}
CUBE_WEB_POSTPROCESS_RAY_INCARNATION_ID=${INCARNATION_ID}
CUBE_WEB_POSTPROCESS_RAY_CA_BUNDLE=${STATE_DIR}/ca.crt
EOF
cat > "$STATE_DIR/agent-env.sh" <<EOF
# Source in isolated host-side test shells only; never paste the token into logs.
export CUBE_WEB_RAY_JOB_ADDRESS="https://127.0.0.1:${LOCAL_PORT}"
export CUBE_WEB_RAY_ADDRESS="auto"
export CUBE_GROUP_RAY_ADDRESS="https://127.0.0.1:${LOCAL_PORT}"
export CUBE_GROUP_RAY_EXPECTED_SESSION="${SESSION}"
export CUBE_GROUP_RAY_INCARNATION_ID="${INCARNATION_ID}"
export CUBE_GROUP_RAY_CA_BUNDLE="${STATE_DIR}/ca.crt"
export CUBE_GROUP_RAY_BEARER_TOKEN="\$(cat ${STATE_DIR}/bearer-token)"
export CUBE_WEB_POSTPROCESS_RAY_EXPECTED_SESSION="${SESSION}"
export CUBE_WEB_POSTPROCESS_RAY_INCARNATION_ID="${INCARNATION_ID}"
export CUBE_WEB_POSTPROCESS_RAY_CA_BUNDLE="${STATE_DIR}/ca.crt"
export CUBE_WEB_POSTPROCESS_RAY_BEARER_TOKEN="\$(cat ${STATE_DIR}/bearer-token)"
EOF
chmod 600 "$STATE_DIR/agent-env.sh"
chmod 644 "$STATE_DIR/endpoint.env"
if [ -n "${BUILD_REVISION:-}" ]; then
  printf '%s\n' "$BUILD_REVISION" > "$STATE_DIR/build-revision.txt"
  chmod 644 "$STATE_DIR/build-revision.txt"
fi

echo "DEPLOY_OK cluster=${NAMESPACE}/${CLUSTER} ray=${RAY_VERSION} session=${SESSION} endpoint=https://127.0.0.1:${LOCAL_PORT}"
echo "STATE_DIR=${STATE_DIR} endpoint_env=${STATE_DIR}/endpoint.env agent_env=${STATE_DIR}/agent-env.sh"
