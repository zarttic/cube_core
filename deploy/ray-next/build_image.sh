#!/usr/bin/env bash
set -euo pipefail

# Compile an immutable context from tracked source plus explicitly selected
# patched files. Required:
#   IMAGE            destination image reference (e.g. registry/namespace/name:tag)
#   PATCH_FILES      whitespace/newline list of repo-relative paths to overlay
#                    (may be empty only when no overlay is intended)
# Optional:
#   EXPAT_SOURCE_IMAGE image on the local runtime containing libexpat.so.1.13.0
#   SOURCE_ARCHIVE   gzip tar of tracked cube_encoder/cube_split/cube_web
#                    (default: src.tar.gz beside this script)
#   PATCH_DIR        root of explicit overlays (default: overlay beside this script)
# Never copies untracked files other than files named in PATCH_FILES.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${IMAGE:?set IMAGE to the destination image reference}"
: "${EXPAT_SOURCE_IMAGE:?set EXPAT_SOURCE_IMAGE to an image containing libexpat.so.1.13.0}"
PATCH_FILES="${PATCH_FILES:-}"
SOURCE_ARCHIVE="${SOURCE_ARCHIVE:-$SCRIPT_DIR/src.tar.gz}"
PATCH_DIR="${PATCH_DIR:-$SCRIPT_DIR/overlay}"
BUILD_CONTEXT="${BUILD_CONTEXT:-$SCRIPT_DIR/build-context}"

if [ ! -f "$SOURCE_ARCHIVE" ]; then
  echo "missing tracked source archive: $SOURCE_ARCHIVE" >&2
  exit 2
fi
if [ ! -f "$SCRIPT_DIR/Dockerfile" ] || [ ! -f "$SCRIPT_DIR/requirements.txt" ] || [ ! -f "$SCRIPT_DIR/ray-jobs-proxy.py" ]; then
  echo "missing deploy/ray-next files beside $0" >&2
  exit 2
fi

rm -rf "$BUILD_CONTEXT"
mkdir -p "$BUILD_CONTEXT/deploy/ray-next"
tar -xzf "$SOURCE_ARCHIVE" -C "$BUILD_CONTEXT"
cp "$SCRIPT_DIR/Dockerfile" "$SCRIPT_DIR/requirements.txt" "$SCRIPT_DIR/ray-jobs-proxy.py" \
   "$BUILD_CONTEXT/deploy/ray-next/"

if [ -n "$PATCH_FILES" ]; then
  for rel in $PATCH_FILES; do
    case "$rel" in
      /*|..*|*"/../"*|*"\\"*) echo "unsafe patch path: $rel" >&2; exit 2 ;;
    esac
    src="$PATCH_DIR/$rel"
    if [ ! -f "$src" ]; then
      echo "missing explicitly selected patch file: $src" >&2
      exit 2
    fi
    case "$rel" in
      cube_encoder/*|cube_split/*|cube_web/*) ;;
      *) echo "patch path must be under cube_encoder/, cube_split/ or cube_web/: $rel" >&2; exit 2 ;;
    esac
    mkdir -p "$BUILD_CONTEXT/$(dirname "$rel")"
    cp "$src" "$BUILD_CONTEXT/$rel"
  done
fi

podman build \
  --format docker \
  --pull=true \
  --tls-verify=false \
  --build-arg "EXPAT_SOURCE_IMAGE=$EXPAT_SOURCE_IMAGE" \
  -t "$IMAGE" \
  -f "$BUILD_CONTEXT/deploy/ray-next/Dockerfile" \
  "$BUILD_CONTEXT"

podman push --tls-verify=false "$IMAGE"
echo "Pushed $IMAGE"
