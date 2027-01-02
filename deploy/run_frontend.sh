#!/usr/bin/env bash
# 前台运行前端 Vite 开发服务（50040），容器内使用 node:22-slim
set -eu
IMAGE=docker.io/library/node:22-slim
PROJ=/home/cubedep/projects/cube_project
# 清理上次残留的同名容器，避免 restart 时报 "name already in use"
/usr/bin/podman rm -f cube_frontend >/dev/null 2>&1 || true
exec /usr/bin/podman run --rm --name cube_frontend --user 0 --network=host \
  -v "$PROJ":"$PROJ" \
  -w "$PROJ/cube_web/frontend" \
  -e HOME=/tmp \
  -e VITE_DEV_API_TARGET="${VITE_DEV_API_TARGET:-http://127.0.0.1:50039}" \
  "$IMAGE" npm run dev -- --host 0.0.0.0 --port 50040
