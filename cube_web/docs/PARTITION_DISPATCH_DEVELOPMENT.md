# 持久化剖分调度（#50 开发阶段）

本阶段提供数据库存储与离线验证的对账组件，不启动新进程，也不改变 Web 或 Ray 的现有行为。
现有 Web 仍直接提交 Ray Job；不要将本阶段视为生产可用的弹性调度。

- 创建 attempt 时可在**同一事务**写入调度意图。达到未结算队列上限会回滚该次 attempt、
  批次状态与计数。普通 attempt 不进入调度队列。预算行在加锁时更新；非默认隔离级别
  遇到序列化冲突时应重试整个事务，不能绕过预算。
- 并行领取时，所有调度器共用同一数据库预算。已领取的 Job 即使提交结果不明、进程重启
  或租约过期，也继续占用名额。接管方复用同一个 Ray submission ID，不能另开一份作业。
- 每次领取递增代次，失去租约的调度器不能确认或释放新代次的预算。确认远端作业终止
  （成功、失败或停止）才释放已领取的名额。租约不是对 Ray 进程存活状态的证明。
  数据库拒绝级联删除占用预算的记录；已结算记录可显式清理后删除关联 attempt。

启用前仍需接入 Web 准入、单独的调度器进程及其生产状态对账，以及排队取消、异步场景绑定/
重试绑定、运行中的批次删除保护。需要确认生产 OpenGauss 兼容和 Ray Jobs API 的提交/查询
故障行为；当前不修改生产集群配置。

隔离数据库测试（使用临时 PostgreSQL 或独立 OpenGauss 测试库，不使用生产连接）：

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<isolated test database DSN>' \
  PYTHONPATH=cube_encoder:cube_split:cube_web \
  python3.11 -m pytest cube_web/tests/test_partition_dispatch_store.py
```

## 下一步组件：独立 Ray 状态对账

`PartitionDispatcher.step()` 目前只供隔离验证。它不是服务入口，不会被 Web、启动钩子或
现有 Ray Driver 启动。只可读取为新模式写入的调度队列，不能接管旧的直提作业。

- 先读取并核实同一个 submission ID、类型及任务标识，再在 DB 留下提交意图，之后才
  调用 Ray。提交超时或重复 ID 都保留原名额并重新查同一 ID，不生成第二个执行身份。
- 代理 404 与 Ray 明确的作业不存在不同。已确认的 Ray Job 后来消失、或提交意图后
  取消但查不到 Job，都保留名额，直到对账；不能仅凭超时、重复 ID 或 404 判定已停止。
- Ray 的 stop 只是请求，不当作终态。已领取任务只有在 Ray 和业务 attempt 均终结后
  才腾出名额；唯一例外是本地已终结、未曾留下提交意图且已核实远端不存在的任务。
- 业务状态仍由现有执行/恢复逻辑维护；当前返回 `business_reconcile_needed` 提醒
  调用方，不修改产物版本、不自动激活或发布。所有调度器从第一次记录提交意图开始，
  必须持续绑定到同一套 Ray 集群及其作业记录。待处理或未对账期间，不得改投另一集群、
  重新初始化 GCS 或清理作业历史。稳定 ID 只能在同一集群内去重，不能跨集群证明作业不存在；
  切换前应停止投递、确认全部旧作业和业务 attempt 已对账后，再切换。此阶段还没有自动
  持久化并验证集群身份的保护。

Web 接入前需把 attempt 受理与场景记录绑定纳入可靠事务/接管流程，将旧的无 Ray ID
失败判断和立即取消流程与新模式隔离，并保证完成、失败与取消的业务恢复先于释放名额。

本地只需运行上面的 PostgreSQL 用例，可以一并加入 `cube_web/tests/test_ray_job_submitter.py`
检查 Jobs API 响应解析。预期提交回执丢失和重复 ID 不生成第二个执行身份，取消不提前释放
预算，失去代次后不能写入回执。验证完成后停止临时数据库即可；没有 Web 开关或持久集群改动
需要回退。实际 openGauss 的 SQL 兼容性、Ray Jobs 回执异常、场景绑定及生产容量都不由该测试证明。

## 隔离 Web 原型：首次受理与任务恢复

默认关闭，原有 Web 直接提交 Ray Job 的行为不变。当前只为隔离验收提供
`CUBE_WEB_DURABLE_PARTITION_ADMISSION=1`，并要求同一隔离数据库的 Ray Jobs 执行模式
（`CUBE_WEB_PARTITION_EXECUTOR=ray_job`）。`CUBE_WEB_DISPATCH_ADMISSION_LIMIT` 默认 50，
计算未结算请求，不等同于 Driver 活跃名额。**不要仅靠打开此开关接生产流量。** 隔离环境使用明确启动的
[独立调度进程](PARTITION_DISPATCH_LOCAL_PROCESS.md)。自动化测试注入假的 Ray 及可控 dispatcher 步进。

- 首次受理的 SceneRun 绑定、attempt 和调度意图同事务提交。Web 停在提交前时旧 claim
  过期可接手；旧进程不能覆盖新 claim。提交后重试原请求标识返回同一任务。过载返回
  HTTP 429 与 Retry-After，原标识可重试，不重复保存 attempt。
- Web 重启、无 Ray Job ID 时仍能看到已受理任务。排队未领取可取消且无远端作业；
  提交不明确时保留取消请求和队列预算，直到对账确认 Ray 作业终态。
- 当前隔离模式拒绝走旧的同目标合并重跑、通用旧重试和质检重试，也不释放未对账的存储；
  尚需补上这些业务联动、共享资源预算及真实 OpenGauss/KubeRay 故障门禁。

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<isolated test database DSN>' \
  PYTHONPATH=cube_encoder:cube_split:cube_web \
  python3.11 -m pytest -q cube_web/tests/test_deferred_scene_admission.py \
    cube_web/tests/test_partition_dispatch_store.py
```

预计首次 API 受理走 HTTP 202；重启后同一任务仍 queued；单次模拟执行只有一份成果；
429 重试、事务绑定失败、排队取消和不明提交取消均有回归。测试退出后关掉本地 Web 客户端
和临时数据库即可。若在后续真实隔离部署中回退，先停新开请求并排空/对账，再关开关；不要
借关开关或删除行直接跳过已受理任务或不明的 Ray 作业。

隔离环境也不能混用新旧 Web 剖分提交器：启用原型前先确认旧入口已停止接新任务，旧任务已
排空。首次请求 ID 撞到旧批次时返回 409，不回送或接管旧任务。尚未绑定且没有持久化 attempt
的失败请求标记可以由同一目标的新 ID 安全替换；旧 ID 会被拒绝，不能再抢占目标。
已经产生 attempt 的正常同目标重跑仍需后续专门接入。Ray Driver 只投影运行中状态；最终状态
用已持久化的 attempt 对账，投影不一致或写入失败时不会提前释放名额。


### 已对账的失败场景重试

只在同一隔离开关下用 `POST /v1/partition/runs/{partition_run_id}/retry-failed`。
原任务必须已失败或取消、Ray/输出已对账并有数据库中的释放回执，实际 SceneRun 仍绑定原任务并可重试。
缺失或已清理的回执不视为已结算。
新 attempt、场景绑定、历史申请任务列表和排队意图在同一事务提交；
重试继续计入原提交账号，不会用通用操作账号绕过配额。只允许整次失败或取消、且没有成功／暂存产出的场景重试；部分成功的旧场景、成功的波段和
质检失败的旧版本不走本入口。
如果原作业仍在对账、绑定已被替换或调用的是质检重试，不返回受理成功。
Web 重启后可用同一个 SceneRun 查看新的任务号；不要把重试 HTTP 409 当成另一次已受理提交。

### 多 schema 迁移与并发准入回归（#57）

调度器只用连接的 `current_schema()` 核对调度列、表和索引，版本标记也必须来自该 schema。
`search_path` 后面的同名对象不能代替缺少的目标对象。已就绪的新 Store 不执行
`ALTER TABLE`，不会因为邻居 schema 也安装了调度表而做重复迁移。若本 schema 的同名索引
被建在其他表上，初始化会回滚并明确失败；请确认真实用途后修复索引归属，不要删其他 schema 的对象。
连接的 `search_path` 应把预定目标放在最前；修复只针对 `current_schema()`，补缺对象不重置已经记录的入库结果。

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<本地可销毁 PostgreSQL DSN>' \
  PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest -q \
  cube_web/tests/test_partition_dispatch_multischema.py \
  cube_web/tests/test_partition_dispatch_store.py
```

预期两个 schema 同时存在时，不会重新写入已安装的版本时间，也不会等待只会阻塞 DDL 的锁；
目标缺版本、表或索引时，仅修复目标。两种隔离级别下，并发请求在队列上限为 1 时只接受
一个任务，未接受的尝试会完整回滚；相同调度入口随后只提交获胜任务。此测试连接可丢弃的
本地数据库且用受控 Ray 客户端。按 #57 复测时，将同一套用例指向临时 openGauss
7.0.0-RC3 测试库，单独记录结果；普通 PostgreSQL 的结果不能代替此次验收。
