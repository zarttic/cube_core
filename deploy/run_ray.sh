#!/usr/bin/env bash
# 前台运行 Ray Head（GCS 6380，Dashboard 8265）
set -eu
exec /home/cubedep/venv/bin/ray start --head \
  --port=6380 --dashboard-host=0.0.0.0 --dashboard-port=8265 \
  --num-cpus=32 --temp-dir=/data/cube_deploy/ray \
  --disable-usage-stats --block
