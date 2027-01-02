#!/usr/bin/env bash
# 启动/重启 cube_web 后端（端口 50039）
set -u
APP=/home/cubedep/projects/cube_project
PY=/home/cubedep/venv/bin/python
cd "$APP" || exit 1
mkdir -p .run

find_pids() { ps -eo pid,args | awk '/venv\/bin\/python -m uvicorn cube_web\.app:app/ && !/awk/ {print $1}'; }

for p in $(find_pids); do kill "$p" 2>/dev/null; done
sleep 3
for p in $(find_pids); do kill -9 "$p" 2>/dev/null; done
sleep 1

PYTHONPATH=cube_encoder:cube_split:cube_web setsid nohup "$PY" -m uvicorn cube_web.app:app \
  --host 0.0.0.0 --port 50039 >> .run/cube_web.log 2>&1 < /dev/null &
sleep 12

echo "进程:"; ps -eo pid,etime,args | awk '/venv\/bin\/python -m uvicorn cube_web\.app:app/ && !/awk/ {print "  " $0}'
echo "监听:"; ss -ltn 2>/dev/null | grep 50039 | sed 's/^/  /'
echo "日志:"; tail -5 .run/cube_web.log | sed 's/^/  /'
