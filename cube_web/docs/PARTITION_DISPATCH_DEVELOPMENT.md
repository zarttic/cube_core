# 持久化剖分调度（#50 开发阶段）

本阶段只增加数据库存储与测试，不启动新进程，也不改变 Web 或 Ray 的现有行为。
现有 Web 仍直接提交 Ray Job；不要将本阶段视为生产可用的弹性调度。

- 创建 attempt 时可在**同一事务**写入调度意图。 达到未结算队列上限会回滚该次 attempt、
  批次状态与计数。普通 attempt 不进入调度队列。预算行在加锁时更新；非默认隔离级别
  遇到序列化冲突时应重试整个事务，不能绕过预算。
- 并行领取时，所有调度器共用同一数据库预算。已领取的 Job 即使提交结果不明、进程重启
  或租约过期，也继续占用名额。接管方复用同一个 Ray submission ID，不能另开一份作业。
- 每次领取递增代次，失去租约的调度器不能确认或释放新代次的预算。确认远端作业终止
  （成功、失败或停止）才释放已领取的名额。租约不是对 Ray 进程存活状态的证明。
  数据库拒绝级联删除占用预算的记录；已结算记录可显式清理后删除关联 attempt。

启用前仍需接入 Web 准入、单独的调度器进程与 Ray 状态对账，以及排队取消、异步场景绑定/
重试绑定、运行中的批次删除保护。需要确认生产 OpenGauss 兼容和 Ray Jobs API 的提交/查询
故障行为；当前不修改生产集群配置。

隔离数据库测试（使用临时 PostgreSQL 或独立 OpenGauss 测试库，不使用生产连接）：

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<isolated test database DSN>' \
  PYTHONPATH=cube_encoder:cube_split:cube_web \
  python3.11 -m pytest cube_web/tests/test_partition_dispatch_store.py
```
