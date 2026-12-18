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

## #52 跨 Driver 资源预算与低容量探针

不配置 `CUBE_WEB_DISPATCH_RESOURCE_POLICY` 时沿用旧的全局 Driver 个数限制。
只在同一隔离作业集群的全部调度进程显式导出相同预算后启用，例如：

```bash
export CUBE_WEB_DISPATCH_RESOURCE_POLICY='{"capacity":{"cpu_millis":6000,"memory_mib":12288,"cube_worker_slot":6},"per_slot":{"cpu_millis":1000,"memory_mib":2048,"cube_worker_slot":1},"max_slots_per_driver":4}'
```

这里的标签只是示例。每个槽位必须预留至少 1000 毫核 CPU、正数 MiB 内存和且仅一个
自定义共用 Worker 资源（数量为 1）。受预算管理的实体、逻辑和碳任务均显式请求 1 Ray CPU
和 1 单位已持久化的 Worker 资源，包括用户容器上限为 0 的默认请求。原有的其他节点/
大内存标签只会进一步收紧放置，不由共用槽位策略单独计量。内存是业务侧保守估计，而非
Pod 内存硬限额；也不替代可调度性、OpenGauss、MinIO 或实际节点容量检查。启用前务必先
停止所有旧版本 poller 和无预算直提入口，并排空旧作业；旧版本不会识别此策略。
活动 Driver 的原配额随数据库预留记录保留；
实例重启、租约接管、配置不一致、提交回执丢失或取消未确认都不会重新发放这部分资源。
相同 Ray Job ID 只有在元数据 slot grant 和共用 Worker 资源名均与原预留完全一致时
才可对账；Driver 启动还会读取同一条数据库记录验证这两个值。旧配额不一致的实例只可接管既有任务的对账，
不能交叉新增预留；待旧预留全部结算后才能按新配置受理。

有 grant 的实体与逻辑 Driver 最多在观察到的合格总槽位之上加一个**实际**待调度分片，
并仍不得超过该 Driver 的旧并行上限、用户容器上限和固定 grant。总容量为零或查询不明时
只试投一个真实任务，不用空占位请求伪造需求。组内失败时，异步取消的引用在 Ray 确认
终结前仍占当前 Driver 槽位；逻辑重试也先等下一轮预算，不立即抢占缩容后的窗口。这里只
能保证投递/跟踪的引用预算，远端进程停止和资源回收须实测。该限制是每 Driver 的探针，全体 Driver
同时还受数据库的 CPU、内存和标签总额度约束。真实扩缩容还需隔离 KubeRay 验证：
记录数据库 `slot_grant/resource_reservation`、Ray 待调度 bundle、新 Pod 首个真实任务，
以及停止投递后的回收；本地假 Ray 不能证明集群做了扩容。

本地验证（同一个临时、可丢弃数据库；不连接生产）：

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<isolated test database DSN>' \
  PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest -q \
  cube_web/tests/test_partition_dispatch_budget.py cube_web/tests/test_dispatch_resource_budget.py \
  cube_web/tests/test_partition_batch_job.py cube_web/tests/test_ray_job_submitter.py \
  cube_split/tests/test_ray_capacity.py cube_split/tests/test_ray_entity_dataset_job.py \
  cube_split/tests/test_ray_logical_partition_job.py
```

预期并发 claim 总资源不超额；无法对账的旧 reservation 不腾位；确认终态才释放，后续作业
按剩余额度获得部分或全部请求，实体与逻辑都不会超过固定 grant。切回旧限制前先停止新受理、
核对待运行和已预留项均结算，再在所有进程移除预算变量；不要修改旧预留或清理 Ray Job
历史。如果有未确认的请求，保留旧配置和同一集群对账。

当前 Python/GDAL 环境下的 9 个 MGRS 几何/拼接旧用例在未修改的 `d220dcf` 上也失败；本阶段
未改格网算法。若只验收调度路径，可在上述命令增加
`-k "not (mgrs and (logical_cover_modes_match_whole_sdk_across_shards or minimal_compacts_parents_across_shards))"`，
不要把它当成 MGRS 正确性或真实集群验收通过。

如需按认证账号和剖分类目公平领取，参见 [#53 隔离启用和回退](PARTITION_DISPATCH_FAIRNESS.md)。
