# #55 质检与入库：共享资源预留及 Ray 作业对账

本阶段为质检和入库提供与 #52 剖分共享的持久化资源台账及协调器接口。
**现有 Web 自动流程、轮询启动和本地执行默认不变。** 不新增 Web API 或生产默认进程；
单独的隔离协调器可显式运行。只读计算路径见
[质检与入库只读计算](PARTITION_DISPATCH_READ_ONLY_COMPUTE.md)。

## 资源与生命周期

- 可信 Web 协调器确认当前业务租约才能预留资源。传入真实业务主键与业务代次：
  质检对应运行 ID 与 attempt 代次，入库对应可复用的业务组标识与本次精确领取令牌。
  组标识必须来自服务端已核对的同一版本范围；不能由请求自由指定，也不能把新领取令牌拼入
  业务主键来规避同组互斥。一个业务键最多有一项活跃预留；同一业务代次不能再次申请，
  新代次也不能在旧代次仍可能运行时开工。Ray 作业用不含业务字段的随机 ID，核对元数据时
  使用业务身份摘要和持久化的清单 SHA-256。质检只用数据库中的请求账号、当前输出和规则
  快照；入库只允许原请求账号、精确领取令牌、已完成且仍被批准的原版本与其单个场景波段。
- 剖分、质检、入库在同一个控制行的修订锁内合计活跃 Driver、CPU、内存和 Worker 槽。
  调度器拿到的实际授予不超过请求、每 Driver 上限和剩余预算。启用 #53 公平策略时，
  活跃任务按同一已认证账号计入硬上限；剖分自身的类目硬限、等待与轮替规则不变。
  本阶段没有跨三类的候选排序，没有质检或入库专属软份额或主动抢占。
- 原 Ray 地址、作业 ID 和完整资源向量不会在接管时修改。提交前，在当前业务与协调租约下
  写入一次性提交许可。作业接受回执遗失、协调进程退出、租约过期、暂停检查、Job API 404
  或取消请求均不回收预算。没有 Ray Job 仍不能推断没有成功过 POST。
- 请求取消之前，Web 按原授权写入业务取消状态。未授予提交许可的，只有持久取消后方可
  结算为 `UNSUBMITTED`。已授予提交许可时，协调者只处理原地址与原作业 ID，
  用未缓存的 Ray Job API 回执核对类型、ID、业务摘要、任务类、清单摘要和 Worker 授予；
  只收到 `SUCCEEDED`、`FAILED`、`STOPPED` 才能回收预算，`stop_job` 收到确认不算终止。
  一次性许可之后若确认请求未送达但仍取不到正确终态，本阶段继续占位；值班应保留状态与日志，
  不重置预留、重发作业或切换 Ray 控制面绕过对账。
- 已确认 Ray 终止只说明该资源预留可以结算，不表示质检通过、达到入库条件或版本已经发布。
  协调器可以按自己的业务键对账，并读取原清单作业的持久结算结果。只有该作业
  `SUCCEEDED` 才读取它的输出；核对输出身份、范围与完整性之后，在真正写入的同一个
  Web 事务内重查原成功回执和当前业务领取，不能沿用之前读取时的授权。业务写入仍由
  既有事务检查版本、质量结果与授权。
  生产提交器必须在申请前预检快照、独立建立有范围限制的结果通道，并验证其可回取；
  仅讲得通可核验的报告/分块信息时才允许由 Web 应用。Ray Driver 和 Worker 不得获得
  数据库写入身份、自动批准或发布权限。可提交的每个 Job 只允许一个直接同步执行的 Worker 槽；
  无法用 Driver 的终态证明另行派出的子任务也已停止。不能用通用 shell 提交器或透传 Web 环境变量替代。

## 升级与隔离验证

继续按 [#50 隔离启动](PARTITION_DISPATCH_LOCAL_PROCESS.md) 排空旧轮询器和直提入口。
针对旧版轮询器仍误连同一数据库的情况，迁移加了数据库兼容保护：只要存在质检或入库的活跃
预留，旧二进制不能新预留剖分 Driver；不影响已有预留对账。这不能拦截绕过持久化队列的直提入口，
不是允许混跑的理由。回退前先停止新准入并在同一目标对账排空，不能删表回退。
当前验证目标为 PostgreSQL；其他数据库对触发器和事务兼容性需单独验证。

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<local isolated PostgreSQL DSN>' \
  PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest -q \
  cube_web/tests/test_postprocess_{dispatch,claim_guards}.py \
  cube_web/tests/test_partition_dispatch_{store,budget,fairness,scheduler}.py \
  cube_web/tests/test_dispatch_{fairness,resource_budget}.py
```

以上使用临时 PostgreSQL 与模拟 Ray Job API，覆盖混合资源竞争、账号/Driver 上限、
旧版预留保护、超时、重启、回执身份、取消与重试代次。不证明集群吞吐、真实
多节点故障恢复、空间类型入库或回读。具备隔离环境后需验证 1/2/4 Worker、端到端质检至少 2 个唯一格网/秒、连接峰值、故障恢复，分开
报告剖分完成、质检完成、#46 的实际入库/回读以及版本发布。

## 单独运行协调器（只用于隔离验收）

现在可以在隔离环境单独运行 Web 协调器。生产 Web 启动默认仍是原来的本地质检与入库；
不要在同一数据库上混跑两套领取循环。先在所有隔离 Web 副本设置
`CUBE_WEB_EMBEDDED_QUALITY_RUNTIME=0`，然后确认：

- `CUBE_WEB_POSTGRES_DSN` 与剖分队列使用同一隔离数据库/schema，资源和公平配置一致。
  `CUBE_WEB_RAY_JOB_ADDRESS` 必须为隔离的 HTTPS Jobs API；不要把已用地址重指向新 Ray
  集群实例来处理仍占位的旧作业。配置 `CUBE_WEB_POSTPROCESS_RAY_EXPECTED_SESSION`、
  `CUBE_WEB_POSTPROCESS_RAY_INCARNATION_ID`（64 位十六进制识别码）、
  `CUBE_WEB_POSTPROCESS_RAY_BEARER_TOKEN` 和可选 `CUBE_WEB_POSTPROCESS_RAY_CA_BUNDLE`。
  私有代理必须认证此代专属令牌，并固定转到一个 Ray 2.55 实例。会话检查在提交前及各 Jobs
  请求前后执行；不因重定向把能力发去别处，也不继承环境代理。控制平面只能供受信任运维访问，
  Ray 的 JobDetails 能显示作业环境中的短期对象能力，禁止记录请求体或这些 URL。
- 设置 `CUBE_WEB_POSTPROCESS_MAILBOX_URL`、`_BUCKET`、`_PREFIX`、`_ACCESS_KEY`、
  `_SECRET_KEY`、可选 `_REGION`（默认 `us-east-1`；显式区域可避免邮箱账号额外的桶区域查询权限；
  全名前缀均为 `CUBE_WEB_POSTPROCESS_MAILBOX`）。邮箱桶与源/产品桶不同，
  必须开启默认服务端加密，这样签名 PUT 写入的结果也在桶内加密。邮箱账号只授权该前缀的
  加密策略查询、输入写入与结果读回/签名，并设置短期限和清理生命周期。作业环境只包含输入 GET 与结果
  PUT 两个短期对象能力，而不包含邮箱账号、PostgreSQL 或生产存储凭据。
- 单槽的隔离 Ray Worker 镜像须含相同的 `cube_web.jobs.postprocess_readonly_job`；
  协调器的 `CUBE_POSTPROCESS_SOURCE_MINIO_BUCKET` / `_PREFIX` 必须与 Worker 一致。
  Worker 另配置 `CUBE_POSTPROCESS_SOURCE_MINIO_ENDPOINT`（仅 HTTPS）、`_TOKEN_FILE`
  （挂载短期 Kubernetes ServiceAccount OIDC 投影令牌，audience 匹配隔离 MinIO STS）、
  `_ROLE_ARN` 与可选 `_REGION`（默认 `us-east-1`）。服务端角色也必须限这一个桶前缀，
  只授予 `s3:GetObject`，不得允许列表、写入、删除或 SQL 身份；不得记录 STS 请求的 URL/查询部分。
  私有隔离 CA 必须通过运行时信任库或 `SSL_CERT_FILE` 提供给协调器和 Worker，不关闭证书校验。
  Worker 不接受静态源密钥环境变量。其它数据库规则和最终入库验收仍在 Web。
- `CUBE_WEB_POSTPROCESS_SHARD_PARALLELISM=1|2|4` 设置单次质检的可并发分片数量。
  全局 Driver/Worker 预算及账号上限仍可能阻止达到该数量。超时之前等待预算；超时后明确
  记录隔离任务未完成，不在远端可能运行时改用本地。碳和逻辑产品沿用原本地入库；
  超出可传输体积或合法 URI 范围的快照只有在预检阶段才能保留原执行路径。

```bash
export CUBE_WEB_DIRECT_POSTPROCESS=1
export CUBE_WEB_EMBEDDED_QUALITY_RUNTIME=0
PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 \
  -m cube_web.jobs.postprocess_scheduler --ack-isolated-scope
```

如独立业务执行器退出，可在同一目标加 `--reconcile-only` 仅处理原作业；
它不会启动、重新提交或下载任何结果，也不需要邮箱凭据。接管时，若数据库从未给出提交许可，
同一协调器已被换代围栏，可关闭其未提交预留；存在提交许可时，即使作业不存在也保持占位。
光学/雷达栅格准备在等待 Ray 时不占用写入连接；写入时重建相同快照，先验证精确成功回执和
当前领取，再一次性提交计算结果、入库状态和验收。真实空间扩展、存储条件和多机需隔离验收。
