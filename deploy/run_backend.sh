#!/usr/bin/env bash
# 前台运行 cube_web 后端（供 systemd 使用）
set -eu
APP=/home/cubedep/projects/cube_project
cd "$APP"
exec env PYTHONPATH=cube_encoder:cube_split:cube_web \
  /home/cubedep/venv/bin/python -m uvicorn cube_web.app:app --host 0.0.0.0 --port 50039
