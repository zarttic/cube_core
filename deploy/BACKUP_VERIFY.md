# cube_project 备份与落地校验记录（2026-11-20）

## 1. 备份源与目标
- 源：`10.3.100.179`（`lyajun`）`/home/lyajun/projects/cube_project`，openEuler aarch64，git HEAD `7e0d38b`（master）
- 目标：`10.136.1.14`（`root`）→ 部署账号 `cubedep`，落地路径 `/home/cubedep/projects/cube_project`

## 2. 搬运方式
两台服务器互不可达（源→目标 22 端口 CLOSED，目标→源“没有到主机的路由”），经 Windows 中转：
源机 `tar -cf - | pigz -1 -p4` → paramiko 单流转发（约 2 MB/s）→ 目标机 `gzip -dc | tar -xf`。
压缩后 1130.6 MB，耗时 9.1 分钟，解包 rc=0。

## 3. 落地结果
- 体积 `du -sh` = 3.5G，文件数 133255（与源机一致）
- `git log --oneline -1` = `7e0d38b fix(web-ui): show partition duration only after completion`（与源机 HEAD 相同）
- 归属已 `chown -R cubedep:cubedep`

## 4. 全量内容比对（md5）
两端各自统计（排除运行期产物 `./.run/*`、`./cube_web/frontend/node_modules/*`、`./.cube_web.env*`、`./deploy/*`、`./cube_web/frontend/.vite/*`）：

```
find . -type f -not -path './.run/*' -not -path './cube_web/frontend/node_modules/*' \
  -not -path './.cube_web.env*' -not -path './deploy/*' -not -path './cube_web/frontend/.vite/*' -print0 \
  | sort -z | xargs -0 -r md5sum > /tmp/manifest.txt
```

| 项 | 源机 | 目标机 |
|---|---|---|
| 文件数 | 106918 | 106918 |
| 逐文件清单 md5 | `4cbacb389521024e0704483791f7d075` | `77a6ef82b53940714285c3c07103bb61` |
| 仅源端存在 / 仅目标端存在 | 0 / 0 | — |
| 内容不一致文件 | **1**：`./cube_web/frontend/package-lock.json`（目标机容器内 `npm install` 补齐 rollup 平台包所致，属预期改动；其余 106917 个文件逐字节一致） |

## 5. 目标机备份归档
- 路径：`/data/cube_deploy/backup/cube_project_20261120.tar.zst`
- 大小 935M（未压缩 3.53 GB），`zstd -t` 校验通过，归档内条目 148161（含目录）
- SHA256：`28581870443e4d542a5db25a0f1b94907dccc33b5fef5b12feb2ec1e6ed244d5`
- 生成命令：`cd /home/cubedep/projects && tar -cf - cube_project | zstd -3 -T8 -o /data/cube_deploy/backup/cube_project_20261120.tar.zst`

## 6. 数据库基线
- `deploy/schema/cube_v3_baseline.sql`（88 KB / 2330 行 / 39 张 `CREATE TABLE`），`pg_dump --no-owner --no-privileges`
- 生成方式：一次性容器 `podman run --rm --network host postgres:16-alpine pg_dump -h 127.0.0.1 -p 15432 -U gaussdb -d cube_v3 ...`
  （说明：systemd 拉起容器后，非 systemd 会话里的 `podman exec` 会因 cgroup 管理方式不一致报 `cgroup.procs: Permission denied`，故改用一次性容器；宿主机自带 `pg_dump` 为 12 版，会因服务端 16.16 版本不匹配而拒绝导出）

## 7. 本次收尾改动
1. 安装 Ray Dashboard 依赖（`aiohttp / aiohttp_cors / prometheus_client / smart_open / virtualenv / grpcio / opencensus / opentelemetry-sdk / opentelemetry-exporter-otlp / opentelemetry-exporter-prometheus / colorful`），Ray Head 由 minimal 模式恢复为完整 Dashboard：`http://10.136.1.14:8265` 返回 200，JobHead 可用
2. `.cube_web.env` 与 `.cube_web.env.source` 权限归位 `cubedep:cubedep 600`（此前 `.source` 为 root 所有，导致归档打包报“权限不够”）

## 8. 最终运行态
`systemctl --user` 六个单元全部 `active (running)`：
`container-cubedb / container-minio / container-redis / cube-ray / cube-web / cube-frontend`
`podman ps`：cubedb(15432)、minio(9100-9101)、redis(6479)、cube_frontend(50040)
监听：50039、50040、15432、9100、9101、6479、6380、8265
端点：`/health?checks=all`=ok（failed_checks 空）、`/GNent`=200、前端=200、MinIO 控制台=200、Ray Dashboard=200

## 9. 收尾第二轮（测试后）改动
1. **`mgrs` 固定为 1.5.4**：1.7.0 的包结构改为 `mgrs._native`，项目 `_bind_raw_mgrs_decoder()` 取不到 `mgrs.core.rt`，退化到 fallback → MGRS 边界/经纬带 15 个用例失败、几何裁剪报 “has no area within domain”。1.4.6/1.5.1 缺 `warnings` 属性同样退化。1.5.4 起 C 解码器直连生效，MGRS 用例全绿。
2. 安装 `pytest` / `pytest-asyncio`，新建测试库 `cube_v3_test` 并跑全量 `pytest -m "not e2e"`：**1124 passed / 5 failed**（详见 `README.md` 第 9 节）。
3. `systemd` 单元补 `ExecStartPre=-/usr/bin/podman rm -f <name>` 与 `ExecStopPost=-/usr/bin/podman rm -f <name>`，`run_frontend.sh` 启动前也清理同名容器：此前 `systemctl --user restart cube-frontend` 会因残留容器名报 `name is already in use` 反复重启失败（已修复并验证 restart）。
4. 归档包已按测试后的最终状态重新生成：`/data/cube_deploy/backup/cube_project_20261120.tar.zst`，934M，
   SHA256 `55b3d3626d226d4a29d345e83747d5f4b1a0bfd31cbbebee4e8ead3fc7dc6804`
