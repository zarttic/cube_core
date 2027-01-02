#!/usr/bin/env bash
# 停止全部组件
set -u
systemctl --user stop cube-frontend.service cube-web.service cube-ray.service 2>/dev/null
systemctl --user stop container-minio.service container-redis.service container-cubedb.service 2>/dev/null
echo "已停止（数据保留在 /data/cube_deploy 与 /home/cubedep/projects）"
