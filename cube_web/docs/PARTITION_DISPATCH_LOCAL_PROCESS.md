# #50 独立调度进程的隔离启动

先阅读 [Web 首次受理、恢复与回退边界](PARTITION_DISPATCH_DEVELOPMENT.md)。此入口没有 Web
启动钩子，不因升级自动运行。只用明确隔离的数据库/schema、RayCluster 及对象存储前缀。
不共享生产 Ray Job 历史；同一队列的所有进程仍必须指向同一个控制平面，且待对账 Job 不可清除。
先确认源影像在该隔离集群可读、输出路径为隔离前缀。

Web 开关 `CUBE_WEB_DURABLE_PARTITION_ADMISSION=1` 只负责写队列；独立进程开关
`CUBE_WEB_DURABLE_DISPATCH_WORKER=1` 只负责继续领取和对账。停止新受理后，保留独立进程
直到已受理任务全部结算。如果有远端提交不明，先查询同一个 submission ID，
不能改接其他 RayCluster 或靠删库表跳过。

```bash
# 在隔离环境注入这些变量；地址和凭据不要写入仓库。
export CUBE_WEB_PARTITION_EXECUTOR=ray_job
export CUBE_WEB_DURABLE_DISPATCH_WORKER=1
export CUBE_WEB_RAY_ADDRESS=auto
export CUBE_WEB_DISPATCH_MAX_ACTIVE=1
# 还需在进程环境显式设置 CUBE_WEB_POSTGRES_DSN 和 CUBE_WEB_RAY_JOB_ADDRESS。
# 还须显式设置隔离 CUBE_WEB_MINIO_ENDPOINT/_BUCKET/_ACCESS_KEY/_SECRET_KEY。
# 这些值不回退到环境文件；不要复用生产凭据。
PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 \
  -m cube_web.jobs.partition_dispatch_scheduler --ack-isolated-scope --once
```

单步只领取或对账一个预留；它退出成功不代表 Ray 完成。去掉 `--once` 才进入轮询，
诊断看 `dispatch.worker.step` 日志的 outcome，以及任务的持久化状态。
空队列不忙等。SIGTERM 不再领取新任务；操作中断后留待同一集群里的协调者按租约接管，
不把进程停止当成 Ray 停止。默认每次回访间隔 5 秒、租约 90 秒；租约必须长于两次
Ray API 超时加 5 秒。这只是下限，SDK 初始化和上传 runtime 包也会花时间，
按隔离实测给租约留足余量。当前所有 dispatcher 需使用一致的活跃 Driver 上限；
CPU/内存/标签跨 Driver 的资源预算仍属 #52，不由此开关保证。
