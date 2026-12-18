# #53 逻辑剖分微批：资格快照与建议清单

本阶段**不会合并或启动 Ray 作业**。它把可信的单景资格保存到持久化队列旁边，并可在
内部生成稳定的分组建议，以便后续实现事务领取。它不改变默认投递、取消、重试、质检或
入库。建议清单不是预留、任务状态或发布权限；旧轮询器完全按单任务处理。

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

## 实际组投递前仍需完成

必须在 #52/#53 同一个数据库事务内排他领取有效成员并冻结组资源额度，验证旧轮询器已经
排空，用组专用 Ray ID 和明确元数据对账。组内取消只应用到对应成员；确认该成员的在途工作
已经终止才可复用额度。独立保存各成员终态，组级失败或 Ray POST 回执不明不能发布任何未完成
成员，也不能提前释放组或重新投递成员。仍需确认实际部署身份源支持所需签名声明，
验证该部署的目录/对象只属于已配置租户，验证 MinIO 对应对象的不可变版本和真实 KubeRay/openGauss 行为，并对比逐景提交与实际微批的
Driver 数、等待 P95、吞吐、内存与数据库连接。当前不声称有微批吞吐收益。
