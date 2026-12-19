#!/usr/bin/env bash
# Build an isolated openGauss 7.0.0-RC3 + PostGIS 2.4.2 container image.
#
# This recipe only builds an image. It does not start a database, connect to a
# database, create extensions, or modify any existing container/service/data.
# PostGIS must still be enabled explicitly in an isolated database later with
# cube_split.scripts.prepare_spatial_database --execute --confirm-database ...
#
# Pinned source inputs live alongside this script in spatial_inputs/:
#   - postgis_2.4.2-2.patch
#   - extension_dependency.h
#   - openGauss_7.0.0-RC3_headers.sha256 (matching-version header manifest)
#
# Requirements on the build host: podman, curl, python3, tar, patch, sha256sum.
# The base image is consumed from local Podman storage and is never pushed.
#
# Usage:
#   bash cube_split/scripts/build_opengauss_postgis_image.sh [OUTPUT_IMAGE]
#
# Environment overrides:
#   BASE_IMAGE=localhost/opengauss:7.0.0-RC3
#   OUTPUT_IMAGE=localhost/og-spatial46:local
#   OPENGAUSS_SERVER_REF=7.0.0-RC3
#   JOBS=$(nproc)
#   WORK_DIR=<temporary directory>
#   KEEP_WORK_DIR=0
#   PODMAN=podman
#   OPENGAUSS_SERVER_INCLUDE_URLS="<https mirror> <https mirror> ..."

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_IMAGE="${BASE_IMAGE:-localhost/opengauss:7.0.0-RC3}"
OUTPUT_IMAGE="${OUTPUT_IMAGE:-localhost/og-spatial46:local}"
if (($# > 0)); then
  OUTPUT_IMAGE="$1"
fi
OPENGAUSS_SERVER_REF="${OPENGAUSS_SERVER_REF:-7.0.0-RC3}"
POSTGIS_TARBALL_URL="${POSTGIS_TARBALL_URL:-https://opengauss.obs.cn-south-1.myhuaweicloud.com/dependency/postgis-xc-master-2020-09-17.tar.gz}"
SPATIAL_INPUTS_DIR="${SPATIAL_INPUTS_DIR:-$SCRIPT_DIR/spatial_inputs}"
POSTGIS_PATCH_FILE="${POSTGIS_PATCH_FILE:-$SPATIAL_INPUTS_DIR/postgis_2.4.2-2.patch}"
EXTENSION_DEPENDENCY_FILE="${EXTENSION_DEPENDENCY_FILE:-$SPATIAL_INPUTS_DIR/extension_dependency.h}"
HEADER_MANIFEST="${HEADER_MANIFEST:-$SPATIAL_INPUTS_DIR/openGauss_${OPENGAUSS_SERVER_REF}_headers.sha256}"
if [[ -z "${OPENGAUSS_SERVER_INCLUDE_URLS:-}" ]]; then
  OPENGAUSS_SERVER_INCLUDE_URLS="https://gitee.com/opengauss/openGauss-server/raw/${OPENGAUSS_SERVER_REF}/src/include https://raw.gitcode.com/opengauss/openGauss-server/raw/${OPENGAUSS_SERVER_REF}/src/include"
fi
POSTGIS_TARBALL_SHA256="d12ddedce8e1286de249a81e07f6c53b39158b44fe0f7385e71c18db5fd142a6"
POSTGIS_PATCH_SHA256="2667c540620043c0d3bdf7ccd038e9d07127d465bae4333190bd75f758791907"
EXTENSION_DEPENDENCY_SHA256="64c7a5c58e4d3766dd242f422c90f27277e2b0e19ff90d185aeca4ae5861cb40"
JOBS="${JOBS:-$(nproc)}"
PODMAN="${PODMAN:-podman}"
PYTHON_BIN="${PYTHON_BIN:-python3}"

for tool in "$PODMAN" curl tar patch sha256sum "$PYTHON_BIN"; do
  command -v "$tool" >/dev/null 2>&1 || { echo "required tool not found: $tool" >&2; exit 1; }
done

"$PODMAN" image inspect "$BASE_IMAGE" >/dev/null 2>&1 || {
  echo "base image not found in local Podman storage: $BASE_IMAGE" >&2
  exit 1
}
BASE_IMAGE_VERSION="$("$PODMAN" run --rm --pull=never --entrypoint /bin/sh "$BASE_IMAGE" -lc \
  'export GAUSSHOME=/usr/local/opengauss; export LD_LIBRARY_PATH="$GAUSSHOME/lib:${LD_LIBRARY_PATH:-}"; "$GAUSSHOME/bin/gaussdb" --version 2>/dev/null | head -1')"
if [[ "$BASE_IMAGE_VERSION" != *"openGauss ${OPENGAUSS_SERVER_REF}"* ]]; then
  echo "base image version does not match OPENGAUSS_SERVER_REF=${OPENGAUSS_SERVER_REF}: ${BASE_IMAGE_VERSION}" >&2
  exit 1
fi
for input in "$POSTGIS_PATCH_FILE" "$EXTENSION_DEPENDENCY_FILE" "$HEADER_MANIFEST"; do
  [[ -f "$input" ]] || { echo "required pinned input not found: $input" >&2; exit 1; }
done

WORK_DIR="${WORK_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/opengauss-postgis.XXXXXX")}"
BUILD_CONTAINER="${BUILD_CONTAINER:-og-postgis-build-$$}"
mkdir -p "$WORK_DIR"
if "$PODMAN" container exists "$BUILD_CONTAINER" >/dev/null 2>&1; then
  echo "build container already exists: $BUILD_CONTAINER" >&2
  exit 1
fi

CONTAINER_STARTED=0
cleanup() {
  rc=$?
  trap - EXIT
  if [[ "$CONTAINER_STARTED" == "1" ]]; then
    "$PODMAN" rm -f "$BUILD_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [[ "${KEEP_WORK_DIR:-0}" == "1" ]]; then
    echo "kept temporary work directory: $WORK_DIR" >&2
  else
    rm -rf "$WORK_DIR"
  fi
  exit "$rc"
}
trap cleanup EXIT

verify_sha256() {
  local path="$1" expected="$2"
  printf '%s  %s\n' "$expected" "$path" | sha256sum -c - >/dev/null || {
    echo "checksum mismatch for $path" >&2
    exit 1
  }
}

verify_sha256 "$POSTGIS_PATCH_FILE" "$POSTGIS_PATCH_SHA256"
verify_sha256 "$EXTENSION_DEPENDENCY_FILE" "$EXTENSION_DEPENDENCY_SHA256"

if [[ ! -f "$WORK_DIR/postgis-xc-master-2020-09-17.tar.gz" ]]; then
  echo "[fetch] PostGIS openGauss source archive"
  curl --proto '=https' --tlsv1.2 -fsSL --retry 3 --connect-timeout 20 --max-time 300 \
    -o "$WORK_DIR/postgis-xc-master-2020-09-17.tar.gz" "$POSTGIS_TARBALL_URL"
fi
verify_sha256 "$WORK_DIR/postgis-xc-master-2020-09-17.tar.gz" "$POSTGIS_TARBALL_SHA256"

echo "[source] extract and patch PostGIS 2.4.2"
tar -xzf "$WORK_DIR/postgis-xc-master-2020-09-17.tar.gz" -C "$WORK_DIR"
if [[ -e "$WORK_DIR/postgis-xc" ]]; then
  echo "unexpected existing source directory: $WORK_DIR/postgis-xc" >&2
  exit 1
fi
mv "$WORK_DIR/postgis-xc-master" "$WORK_DIR/postgis-xc"
if ! patch --batch --forward -d "$WORK_DIR/postgis-xc" -p1 < "$POSTGIS_PATCH_FILE" > "$WORK_DIR/patch.log" 2>&1; then
  failed_files="$(awk '/^patching file /{file=$3} /^Hunk .* FAILED/{print file}' "$WORK_DIR/patch.log" | sort -u)"
  if [[ "$failed_files" != "postgis-2.4.2/postgis_raster--2.4.2.sql" ]]; then
    cat "$WORK_DIR/patch.log" >&2
    exit 1
  fi
  echo "[source] ignored known raster-only hunk failure (PostGIS is built with --without-raster)"
fi
find "$WORK_DIR/postgis-xc" -name '*.rej' -delete

echo "[container] start isolated build container $BUILD_CONTAINER"
"$PODMAN" run -d --name "$BUILD_CONTAINER" --entrypoint /bin/sh \
  -v "$WORK_DIR:/build:rw" "$BASE_IMAGE" -c "sleep infinity" >/dev/null
CONTAINER_STARTED=1

echo "[container] install build tools"
"$PODMAN" exec "$BUILD_CONTAINER" sh -lc \
  'dnf install -y gcc gcc-c++ make autoconf automake libtool patch python3-devel libaio-devel >/dev/null'

echo "[headers] collect base-image server headers"
mkdir -p "$WORK_DIR/server_include"
"$PODMAN" cp "$BUILD_CONTAINER:/usr/local/opengauss/include/postgresql/server/." "$WORK_DIR/server_include/"
cp "$EXTENSION_DEPENDENCY_FILE" "$WORK_DIR/server_include/extension_dependency.h"

echo "[headers] verify/fetch pinned openGauss ${OPENGAUSS_SERVER_REF} headers over verified TLS"
"$PYTHON_BIN" - "$WORK_DIR/server_include" "$HEADER_MANIFEST" "$OPENGAUSS_SERVER_INCLUDE_URLS" <<'PY'
from __future__ import annotations

import hashlib
import pathlib
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

root = pathlib.Path(sys.argv[1])
manifest = pathlib.Path(sys.argv[2])
base_urls = [url.rstrip("/") for url in sys.argv[3].split()]
if not base_urls:
    raise SystemExit("no openGauss header mirror configured")
for base_url in base_urls:
    if urllib.parse.urlparse(base_url).scheme != "https":
        raise SystemExit(f"header mirror must use https: {base_url}")
tls_context = ssl.create_default_context()

expected = {}
for line in manifest.read_text(encoding="utf-8").splitlines():
    line = line.strip()
    if not line or line.startswith("#"):
        continue
    digest, rel = line.split(None, 1)
    rel = rel.strip()
    if len(digest) != 64 or not rel:
        raise SystemExit(f"invalid header manifest line: {line}")
    expected[rel] = digest

missing = []
for rel, digest in sorted(expected.items()):
    target = root / rel
    if target.is_file():
        actual = hashlib.sha256(target.read_bytes()).hexdigest()
        if actual != digest:
            raise SystemExit(f"matching-version header checksum mismatch: {rel}")
        continue
    missing.append((rel, digest))

failures = []
for rel, digest in missing:
    data = None
    quoted = urllib.parse.quote(rel, safe="/._-")
    for base_url in base_urls:
        url = f"{base_url}/{quoted}"
        for attempt in range(3):
            try:
                with urllib.request.urlopen(url, timeout=30, context=tls_context) as response:
                    candidate = response.read()
                break
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    candidate = None
                    break
                if exc.code == 429 and attempt < 2:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                print(f"[headers] HTTP {exc.code}: {rel} ({base_url})", file=sys.stderr)
                candidate = None
                break
            except Exception as exc:
                print(f"[headers] fetch failed: {rel} ({base_url}): {exc}", file=sys.stderr)
                candidate = None
                break
        if candidate is not None:
            actual = hashlib.sha256(candidate).hexdigest()
            if actual != digest:
                print(f"[headers] checksum mismatch from mirror: {rel} ({base_url})", file=sys.stderr)
                continue
            data = candidate
            break
    if data is None:
        failures.append(rel)
        continue
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)

if failures:
    raise SystemExit(f"failed to fetch verified pinned headers: {', '.join(failures[:10])}")
print(f"[headers] prepared {sum(1 for p in root.rglob('*') if p.is_file())} verified server headers", file=sys.stderr)
PY

"$PODMAN" exec "$BUILD_CONTAINER" sh -lc \
  'cp -a /build/server_include/. /usr/local/opengauss/include/postgresql/server/'

echo "[build] compile GEOS, PROJ, JSON-C, libxml2 and PostGIS 2.4.2"
"$PODMAN" exec -i -e JOBS="$JOBS" "$BUILD_CONTAINER" /bin/bash -s <<'EOS'
set -euo pipefail
 export GAUSSHOME=/usr/local/opengauss
 export PATH="$GAUSSHOME/bin:$PATH"
 export LD_LIBRARY_PATH="$GAUSSHOME/lib:$GAUSSHOME/lib/postgresql:$GAUSSHOME/install/geos/lib:$GAUSSHOME/install/proj/lib:$GAUSSHOME/install/json/lib:$GAUSSHOME/install/libxml2/lib:${LD_LIBRARY_PATH:-}"
PYTHON_INCLUDE="$(python3 -c 'import sysconfig; print(sysconfig.get_path("include"))')"
export C_INCLUDE_PATH="$PYTHON_INCLUDE${C_INCLUDE_PATH:+:$C_INCLUDE_PATH}"
export CPLUS_INCLUDE_PATH="$PYTHON_INCLUDE${CPLUS_INCLUDE_PATH:+:$CPLUS_INCLUDE_PATH}"

cd /build/postgis-xc/geos-3.6.2
./configure --prefix="$GAUSSHOME/install/geos"
make -j"$JOBS"
make install

cd /build/postgis-xc/proj-4.9.2
./configure --prefix="$GAUSSHOME/install/proj"
make -j"$JOBS"
make install

cd /build/postgis-xc/json-c-json-c-0.12.1-20160607
./configure --prefix="$GAUSSHOME/install/json"
make -j"$JOBS"
make install

cd /build/postgis-xc/libxml2-2.7.1
./configure --prefix="$GAUSSHOME/install/libxml2"
make -j"$JOBS"
make install

cd /build/postgis-xc/postgis-2.4.2
CFLAGS='-O2 -fpermissive -DPGXC -pthread -D_THREAD_SAFE -D__STDC_FORMAT_MACROS -DMEMORY_CONTEXT_CHECKING -w' \
CC=g++ \
./configure \
  --prefix="$GAUSSHOME/install/pggis2.4.2" \
  --with-pgconfig="$GAUSSHOME/bin/pg_config" \
  --with-projdir="$GAUSSHOME/install/proj" \
  --with-geosconfig="$GAUSSHOME/install/geos/bin/geos-config" \
  --with-jsondir="$GAUSSHOME/install/json" \
  --with-xml2config="$GAUSSHOME/install/libxml2/bin/xml2-config" \
  --without-raster \
  --without-topology
make -j"$JOBS"
make install

# Install the runtime shared libraries and extension catalog files in the
# locations used by the openGauss server (matches the tested image layout).
cp -L "$GAUSSHOME/install/geos/lib/libgeos-3.6.2.so" "$GAUSSHOME/lib/libgeos-3.6.2.so"
cp -L "$GAUSSHOME/install/geos/lib/libgeos_c.so.1" "$GAUSSHOME/lib/libgeos_c.so.1"
cp -L "$GAUSSHOME/install/proj/lib/libproj.so.9" "$GAUSSHOME/lib/libproj.so.9"
cp -L "$GAUSSHOME/install/json/lib/libjson-c.so.2" "$GAUSSHOME/lib/libjson-c.so.2"
cp -a "$GAUSSHOME/install/pggis2.4.2/lib/liblwgeom-2.4.so.0.0.0" "$GAUSSHOME/lib/liblwgeom-2.4.so.0.0.0"
ln -sf liblwgeom-2.4.so.0.0.0 "$GAUSSHOME/lib/liblwgeom-2.4.so.0"
mkdir -p "$GAUSSHOME/share/postgresql/extension"
cp /build/postgis-xc/postgis-2.4.2/postgis.control "$GAUSSHOME/share/postgresql/extension/postgis.control"
cp /build/postgis-xc/postgis-2.4.2/postgis--2.4.2.sql "$GAUSSHOME/share/postgresql/extension/postgis--2.4.2.sql"

test -f "$GAUSSHOME/lib/postgresql/postgis-2.4.so"
if ldd "$GAUSSHOME/lib/postgresql/postgis-2.4.so" | grep -q "not found"; then
  echo "unresolved PostGIS shared-library dependency" >&2
  ldd "$GAUSSHOME/lib/postgresql/postgis-2.4.so" >&2
  exit 1
fi
EOS

echo "[image] commit $OUTPUT_IMAGE"
"$PODMAN" commit \
  --change 'ENTRYPOINT ["/entrypoint.sh"]' \
  --change 'CMD ["gaussdb"]' \
  "$BUILD_CONTAINER" "$OUTPUT_IMAGE" >/dev/null

echo "[done] image ready: $OUTPUT_IMAGE"
echo "[done] enable PostGIS only in an explicit isolated database, e.g.:"
echo "       python -m cube_split.scripts.prepare_spatial_database --postgres-dsn <DSN> --execute --confirm-database <database>"
