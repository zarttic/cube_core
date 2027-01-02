#!/usr/bin/env bash
# 查看部署状态
set -u
echo "=== systemd --user 单元 ==="
systemctl --user --no-pager --lines=0 status container-cubedb container-minio container-redis cube-ray cube-web cube-frontend 2>/dev/null | sed 's/^/  /'
echo "=== podman 容器 ==="
podman ps --format "  {{.Names}}\t{{.Status}}\t{{.Ports}}"
echo "=== 端口监听 ==="
ss -ltn 2>/dev/null | grep -E ':(15432|9100|9101|6479|50039|50040|6380|8265)' | sed 's/^/  /'
echo "=== 后端健康检查 ==="
curl -s "http://127.0.0.1:50039/health?checks=all" | python3 -c "import sys,json;d=json.load(sys.stdin);print('  status:',d['status']);[print('  ',k,v.get('status')) for k,v in d['checks'].items()]" 2>/dev/null
echo "=== 前端 ==="
curl -s -o /dev/null -w "  http_code=%{http_code}\n" http://127.0.0.1:50040/
