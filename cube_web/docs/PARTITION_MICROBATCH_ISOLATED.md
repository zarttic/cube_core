# #53 隔离环境微批运行与验收

默认仍逐景提交。微批只接逻辑 Geohash、单景/单 COG 的光学任务；同账户、同已验证授权版本、同权限范围、同执行配置，且不共享写入目标。每组至多四个候选、总成本受限，一个 Ray Driver 依次执行原任务，保留独立的任务 ID、输出版本和取消语义。每个成员结束时确认下属 Ray 引用已停，再把共享 Worker 名额交给下一成员；无法证明时不继续。取消一个成员不会停止整个组。只有查到准确的终态作业才能释放；未进入的任务可回到单景队列。

## 启用前必须实测的两个边界

1. **源对象采用内容寻址，已写入名称不能改变。** 选择独立输入 bucket/prefix。可信写入端必须计算上传内容的完整 SHA-256，并保存为 `<prefix>/<SHA256>.tif` 和 `x-amz-meta-checksum-sha256`；不能代签调用方未经校验的元数据。验证已有名称的再次 PUT（包括并发、拷贝、多段上传）、删除标记、按版本删除、生命周期或复制替换都不能改变读出的对象。仅启用版本控制或 COMPLIANCE 不足以阻止对同名键创建新版本。Worker 和调度器的专用源凭证只允许该前缀的读、版本元数据及保留期检查。
2. **Jobs API 只对应这次集群实例。** 使用 HTTPS、可信 CA 和独立的每实例 bearer；私有入口只转发到该固定 head。可信启动流程为该集群设置独有的 64 位十六进制标记，记录同一保护入口实际返回的 Ray 2.55 `/api/version` 的 `session_name`。如果 head 更换、路由或令牌变更，不要用旧入口去清算新集群。客户端禁用重定向和系统代理；组 Driver 还检查实际连接的本地 Ray 运行时 session。Ray 的 session name 是额外对照，不是认证凭证。不能确认原终态的组继续占用预算。

只有 OAuth 已签名的组织、受众、稳定用户名/主体、管理员角色和 `authorization_version` 一致才入微批；过期或目录/权限变更使该候选不再执行。部署必须验证签发端的授权版本与令牌有效期符合实际撤销策略，微批兜底也不代替普通单景路径自己的撤权；如果没有该签发约定则保持关闭。先在隔离集群完成负例测试，不要把任意十六进制字符串当作证明。

## 显式配置

- 先完成 [#49 本地验收](KUBERAY_49_LOCAL_ACCEPTANCE.md) 的隔离 scope、共享预算和原子受理前置项；排空并升级所有旧调度器/Driver。Web 捕获按 [微批开发说明](PARTITION_MICROBATCH_DEVELOPMENT.md) 设置 `CUBE_WEB_MICROBATCH_CAPTURE=1` 和 bucket、execution epoch、issuer、audience、tenant。
- 混合调度器设置 `CUBE_WEB_MICROBATCH_DISPATCH=1`；组 Driver 镜像或受保护 Pod 环境才设置 `CUBE_WEB_MICROBATCH_RUNNER=1`。保持至少 150 秒调度租约。可设置 `CUBE_GROUP_MAX_COST`（默认 40000）。
- `CUBE_GROUP_RAY_ADDRESS` 与单景的 `CUBE_WEB_RAY_JOB_ADDRESS` 一致；独立设置 `CUBE_GROUP_RAY_EXPECTED_SESSION`、`CUBE_GROUP_RAY_INCARNATION_ID`、`CUBE_GROUP_RAY_BEARER_TOKEN`，必要时设置 `CUBE_GROUP_RAY_CA_BUNDLE`。令牌、组 Driver 的数据库及对象存储凭证由受保护 Pod 配置挂载，不放进组任务参数或日志。
- `CUBE_GROUP_SOURCE_PREFIX`、`CUBE_GROUP_SOURCE_POLICY_SHA256`（实测策略报告的 SHA-256）、`CUBE_GROUP_SOURCE_MINIO_ENDPOINT`、`CUBE_GROUP_SOURCE_MINIO_ACCESS_KEY`、`CUBE_GROUP_SOURCE_MINIO_SECRET_KEY`，必要时设置 `CUBE_GROUP_SOURCE_MINIO_CA_BUNDLE`。组源探针与所有逻辑引用读取方须使用同一个 TLS MinIO 服务（CUBE_WEB_MINIO_SECURE=1，CUBE_WEB_MINIO_ENDPOINT 与组源 endpoint 相同），不能用另一个同名 bucket 的证据。不存在完整的当前版本、同版本保留和签名授权证据就不进微批。

使用持续运行的独立派发进程。混合模式不支持 --once 或用 cron 反复启动单次派发：

```sh
python -m cube_web.jobs.partition_dispatch_scheduler --ack-isolated-scope
```

## 逐项验收

- 相同数据和计算参数分别跑逐景与微批；对齐每个任务的行数、键、输出值、逻辑引用、失败、取消和重跑结果。按实际远端 ID 去重，比较 Job 数、等待 P95、吞吐、Driver RSS 和 PostgreSQL 峰值连接；不把调度器数据库查询耗时当端到端结果。
- 运行一批大任务和两个用户的小任务；加入低优先级排队任务，分别测关闭与开启微批后的首任务时间。检查单用户/类/全局名额，特别是同时有质量或入库读任务。
- 注入提交回包丢失、controller 重启、单成员取消、成员失败、未进入成员、控制面会话错配、对象覆盖拒绝。预期不会创建第二个 Job，不会提前释放，不影响其他成员，未执行的候选可安全回到单景。
- 关闭新分组时设 CUBE_WEB_MICROBATCH_DRAIN=1（优先于新分组开关）；同版本混合调度器与原私有 Ray 入口继续核对已有分组，直至它们清算完成。不要直接切到旧调度器，也不要通过改数据库清除未知的远端状态。

### 依赖背压

可在所有隔离派发进程统一设置 CUBE_WEB_DISPATCH_PRESSURE_GATE=1、CUBE_WEB_DISPATCH_PRESSURE_OBJECT（本 bucket 内既存、非空、只读的探针对象键）和 CUBE_WEB_DISPATCH_PRESSURE_DB_CONNECTIONS（由 DBA 按数据库连接余量定，要高过正常连接池空闲会话）。MinIO 必须启用 TLS，并以 CUBE_WEB_DISPATCH_PRESSURE_MINIO_ACCESS_KEY / CUBE_WEB_DISPATCH_PRESSURE_MINIO_SECRET_KEY 配置仅能读取该探针对象的凭证。数据库达到该会话数或 MinIO 探针失败时暂缓新单景、微批和启用了同一探针的质检/入库 Worker，20 秒后重采；继续对账已有 Ray Job。健康时每 5 秒最多异步采样一次。直接质检或入库若已经领取业务租约，压力持续到其超时会记录失败，不会保证无限等待。它是基于保守阈值的限流，不能替代数据库或 MinIO 自身的配额。

### 对照结果汇总

用 `python3.11 cube_web/scripts/check_microbatch_comparison.py trace.json` 核对一组实际的逐景/微批对照。
JSON 顶层包括 `schema_version:1`、真实共同实验条件文档的 `matching_conditions_sha256`、`singleton` 和 `microbatch`。
每臂独立记录使用的条件摘要 `conditions_sha256`、`tasks`、`driver_rss_bytes_peak`、`db_connections_peak`、`resource_samples`、
`first_resource_sample_at` 和 `last_resource_sample_at`，资源窗口覆盖全部任务。
每个原始工作填写 `task_id`、真实 `ray_submission_id`、`work_fingerprint`、`owner_key`、`authority_scope`、
从各自实际输出独立生成的 `semantic_output_sha256`、`status:succeeded`、`accepted_at`、`worker_started_at` 和 `terminal_at`。
后三个时间采用同一实验时钟上的秒。工作、用户、权限、语义输出以 SHA-256 脱敏；
工作指纹不含该臂的 attempt ID。首次 Worker 实际开始减受理时间为等待；
对照脚本核对两臂不共用任务/Job ID、声明的条件摘要一致、工作和结果一致，分别报告 Job 数和耗时，不假定微批一定更快。摘要不代替原始条件记录。
