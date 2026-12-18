# #53 逻辑剖分微批：资格快照与建议清单

本阶段已有可隔离测试的真实分组预留、对账和逐景执行框架，但**没有接入生产 dispatcher 或
MinIO 版本钉住的实际 Ray 入口**。已有的建议清单仍不授予任何预留、任务状态或发布权限。
默认 Web 与旧轮询器完全按单任务处理；不改变重试、质检或入库入口。

## 哪些任务能生成建议

- 正常 OAuth 认证中间件先验证签名，然后只接受预期签发方和唯一受众、明确签名的单一租户 `tenant_id`、账号和
  `sub`、有效期限（以及存在时的起效时间）、管理员角色，以及身份源签发的 `authorization_version`。不保存
  JWT、密钥，也不相信表单里的同名字段。身份源没有签发版本、认证被关闭、或过期时走普通
  单任务路径。捕捉时的授权版本不等于在线吊销查询；本阶段不会查询身份源或下载源对象。
- 仅首次入队的单数据集、单景、单 COG 光学逻辑剖分，且使用 EPSG:4326 源范围和 geohash。
  目录中的数据集隐藏角色必须一致，波段、对象 URI、校验和及目录版本需与绑定时吻合。
  候选执行契约、Worker 上限、运行版本一致；目标数据集和源对象 URI 必须各不相同。
  仅接受无端口、无转义、无空路径段的规范对象键，避免不同 URI 实际指向同一对象。
  成本由经纬度范围与 geohash 级别推导格元数，再乘波段数，不用请求里未生效的格元上限。
- 建议为 2–8 个任务，稳定 ID 由相同成员及契约生成；各成员仍保有自己的任务 ID。生成建议
  时重新查排队状态、到期时间、当前存储资料及执行版本。不合格或变更返回无建议，既不报废
  单任务，也不会将推荐组当成独占锁。已保存的建议可以失效；不能仅凭 ID 执行它。

## 隔离开关与验收

先按 [持久化受理与独立轮询](PARTITION_DISPATCH_LOCAL_PROCESS.md) 配置临时数据库。
若要**捕捉资格**，在隔离 Web 进程设置如下示例。仅适用于确实签发所需声明的测试身份源，
没有这些信息时不要伪造授权版本；可以直接用下面的签名测试令牌与 ASGI 回归验收。

```bash
export CUBE_WEB_MICROBATCH_CAPTURE=1
export CUBE_WEB_MICROBATCH_ISSUER=https://your-isolated-issuer.invalid
export CUBE_WEB_MICROBATCH_AUDIENCE=cube-isolated
export CUBE_WEB_MICROBATCH_TENANT=cube-isolated-tenant
export CUBE_WEB_MICROBATCH_SOURCE_BUCKET=cube-isolated-source
export CUBE_WEB_MICROBATCH_EXECUTION_EPOCH=isolated-build-1
```

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<local test-only PostgreSQL DSN>' \
  PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest -q \
  cube_web/tests/test_partition_microbatch.py \
  cube_web/tests/test_partition_dispatch_fairness.py \
  cube_web/tests/test_deferred_scene_admission.py \
  cube_split/tests/test_logical_member_fence.py
```

预期兼容的两个已认证候选在进程重启或并发建议时得到同一分组 ID，伪造身份、其他授权版本、
其他目录可见范围、资产或波段已改动、成本过高、已取消成员均不分组。即使已有建议，假 Ray
仍分别提交两个原始任务 ID。关闭资格捕捉后不写新资格；已保存建议不会启动任何作业，
普通队列不需要迁移或重新提交。不要清理正常的活动预留。

逻辑执行器另提供一个尚未启用的逐景边界：退出一景时核对已跟踪的 Ray 引用；取消回执
不等于终止，提交后没有返回引用、超时或就绪状态不可信都会拒绝继续下一景。本地替身只能
证明不继续复用尚不可对账的引用，并不代表节点物理资源已经回收。

## 当前隔离组路径

内部组领取需要调用方提交已独立验证的不可变对象版本证明（同一签名租户、规范 URI 和 SHA-256）；
**不是把数据库里已有的 checksum/URI 当成物理对象版本**。当前没有生产证明提供者。缺少证明、
已排队目录发生改变或者不是公平策略选出的队头，均不分组，交给正常单任务调度。
同一数据库事务内锁定成员和目录记录，只计一份 Driver/用户/类型预算。成员原有任务 ID
不变；成员队列行被暂停并只由独立的组租约领取。锁过期或提交回执丢失，需要在已验证的
原 Ray 集群查同一组 ID。POST 权限只发一次，即使随后返回不存在也不会再 POST。组释放须
保有精确匹配的 Ray 终态回执（目标集群、组与任务 ID、完整成员/配额清单哈希），不是 POST
回执；已持久化的终态证明可跨调度重启继续对账。关闭组前不能停掉对账；旧版本轮询进程不得
与组投递混跑。

本地组执行入口使用显式的版本验证与执行接口；一个 Driver 只能逐景执行，单景取消不触发
组 STOP，进入过的景只有在逻辑 Ray 引用有确定收据且原任务持久化终态后才能继续下一景。
组 Ray 已终态也不等于组额度可释放：需要逐景准确投影，且不能有已进入但边界没有收据的景。
Driver 只接受保护配置中的 `CUBE_WEB_RAY_ADDRESS=auto`，执行前还验证实际连接的 Ray 2.55
worker session，防止控制面正确但嵌套任务发到另一集群。
确认组终态后，从未进入执行且仍是原绑定/排队状态的景以原任务 ID 回到单任务队列；
不把未开跑的景误标失败，也不修改已经产生的成果。
不明确时保留预留，不通过删队列记录、重提其他 ID 或把最终输出标记成功绕过。

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<local test-only PostgreSQL DSN>'   PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest -q   cube_web/tests/test_microbatch_group_store.py   cube_web/tests/test_partition_microbatch.py cube_split/tests/test_logical_member_fence.py
```

## 实际组投递前仍需完成

先确认部署身份源签发受信任的预期声明且目录/对象属于配置租户，再实现并验证可在 Worker
读取端钉住确切不可变对象版本的适配器。逻辑索引引用的是不带版本 ID 的 URI，因此输入前缀还必须在部署时验证写入后
禁止覆盖和删除，仅有路径、目录校验和或普通 ETag 不足以允许组合执行。用隔离 KubeRay 验证组 Driver 的 Ray Job 元数据、重启/租约接管、取消隔离、对象与数据库
结果，以及引用处于不确定状态时恢复/释放的运维流程；当前该情况宁可保留预算。真实 openGauss、
MinIO 和负载性能尚未验证。实际收益需对照逐景提交与微批的 Driver 数、等待 P95、吞吐、内存和
数据库连接峰值；当前没有可报告的微批吞吐收益。
