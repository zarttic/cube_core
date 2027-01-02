#!/usr/bin/env bash
# 启动全部组件（rootless podman 容器 + 应用服务）
set -u
systemctl --user start container-cubedb.service container-minio.service container-redis.service
sleep 5
systemctl --user start cube-ray.service
systemctl --user start cube-web.service
systemctl --user start cube-frontend.service
sleep 5
systemctl --user --no-pager --lines=0 status container-cubedb container-minio container-redis cube-ray cube-web cube-frontend | sed 's/^/  /'
