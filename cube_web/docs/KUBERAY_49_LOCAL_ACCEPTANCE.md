# #49 本地逐项验收

先在可丢弃的 openGauss schema、MinIO 前缀、缓存和独立 RayCluster 命名空间验证。
用实际环境配置注入地址与凭据；不要把它们写进报告。保留同一份四波段 GF-1 ARD
原始对象标识、波段、bbox、CRS、格网层级、覆盖模式、压缩配置和冷热缓存状态。
没有可用的隔离集群时，只验收代码与模拟控制流，不能标为真实通过。

| Issue | 本地操作 | 应看到的结果 |
| --- | --- | --- |
| #50 | 同时提交，留一个排队任务，重启调度器；让 Ray 接受 job 但丢掉提交回执；在运行及提交不明时分别取消 | 受理有持久化记录；同一 Ray submission ID 留有可对账状态；取消或租约到期不提前释放活作业预算；退出后才回收；无重复发布 |
| #51 | 隔离环境开启容量刷新，从节点不足变为增加 Worker；对照旧开关关闭的行为，再检查闲置、资源标签缺失、回收与状态查询超时 | Driver 无需重启即可观察到合格节点变化；不把忙碌算成零节点、不把回收节点算成可投递容量；无合格节点时有界等待 |
| #52 | 多 Driver 并发提交，先不扩容，记录数据库积压与 Ray 未满足请求，再观察新节点接活和缩回下限 | 多 Driver 合计不超业务预算；真实需求能触发扩容；任务结束后释放引用和预算，空闲节点自动回落 |
| #53 | 两个用户同时提交：一个用户连续大批，另一个穿插小批；模拟数据库或 MinIO 背压；在微批中取消一景 | 小批在大批完结前开始；低优先级有等待补偿；拥塞时减少投递；单景失败、重试和权限互不串扰 |
| #54 | 按同一批影像对照默认策略和存储位置偏好，中途加入／移除 Worker | 优先复用近端缓存，但新 Worker 也实际接活；记录下载字节、缓存命中、吞吐与长尾；格网与索引无缺失和重复 |
| #55 | 在 1、2、4 个 Worker 下跑同一质量规则快照，再手动入库和手动发布；演练迟到结果及失败重试 | 质检唯一格网数和结果一致；新增 Worker 确实执行计算；失败或无授权不自动发布；入库和发布分别验证 |
| #56 | 10、50、100 景分别持续投递并观察扩缩容；另做单景独立验收、调度器重启、Worker 丢失、存储短暂不可用、取消 | 多景看吞吐、排队 P95、错误与资源峰值；单景分别报告提交→输出可见、首 Worker 开始→末 Worker 结束、质检提交→结果持久化、入库和发布；数据正确性须用格网、对象、像元和掩膜逐项核验 |

## 已可在本地运行

- **#50 数据库底座**：运行 [持久化调度存储测试](PARTITION_DISPATCH_DEVELOPMENT.md)。
  这不证明 Web 已移除直提模式，也不证明真实 Ray 已接入。
- **#51 观测**：
  ```bash
  PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest -q \
    cube_split/tests/test_ray_capacity.py cube_split/tests/test_ray_entity_dataset_job.py \
    cube_web/tests/test_ray_job_submitter.py
  ```
  隔离集群配置和回退见 [KubeRay 运行说明](KUBERAY_OPERATIONS.md)。
- **#53 微批与逐景**：见 [隔离配置和配对证据](PARTITION_MICROBATCH_ISOLATED.md)。先证实
  独立源对象的不可变策略和私有 Ray 入口，再开启分组；默认逐景。
- **#55 只读 Worker**：见 [质检和入库调度](PARTITION_DISPATCH_POSTPROCESS_RESERVATIONS.md)；
  权限、锁、当前输出版本和最终事务仍由业务控制器管理，不自动发布。
- **#56 离线证据计算**：
  ```bash
  PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 \
    cube_web/scripts/check_scheduler_evidence.py <你本地采集的-trace.json>
  ```
  退出 0 表示输入中可判定的计量门槛通过；1 表示门槛未达到；2 表示证据无效或不完整。
  它不会访问数据库、对象存储、K8s 或 Web。它不会证明故障恢复、晶格／像元一致性、时钟同步、
  实验隔离或资源峰值，仍需保留原始报告。

## 离线证据格式 v1

顶层为 `{"schema_version":1, "load_runs":[...], "independent_runs":[...]}`。
所有时间统一为同一实验时钟上的秒；记录源系统不一样时先核对时钟偏差，
不可混用单进程单调时钟和另一台机器的绝对时间。原始标识用可复核的匿名值或哈希。

- 每组负载传 `target_scenes`（10/50/100 各一组）、`observed_at`、`tasks` 和 `snapshots`。
  task 记录 `task_id`、`owner_key`、`kind`（main/small）、`status`、`submitted_at`、
  该次工作真实 `worker_started_at`（未开始则留空）、终态 `terminal_at`；main 另带
  `source_fingerprint`，同源重复提交保留同一个指纹。快照按时间递增，带 `at`、
  `active_worker_ids`、当前**这组试验任务**的 `busy_worker_ids`、`queued`、`oldest_wait_seconds`，
  在第一次提交前记录空队列的初始值；持续采样，先保留「队列和任务已排空但 Worker 数未缩回」快照，
  再保留缩回快照。如果缩回早于下次采样，结果不证明先后顺序，应提高采样频率再测。
  正常负载验收要求 10/50/100 景主任务全部成功；受控取消／故障属于另一个演练，不算成功压力样本。
- 每个独立单景传 `grid`（geohash/mgrs/isea4h 各一组）、`bands:4`、
  `source_fingerprint`、`partition_status`、`submitted_at`、`first_worker_started_at`、
  `last_worker_finished_at`、`output_visible_at`、`ingested`、`published`，
  以及 `quality` 对象的 `status`、`submitted_at`、`persisted_at`、`unique_grid_ids`。
  质检按规范格网 ID 去重，不把波段、规则或重复的结果行算成独立格网。
  `quality.download_wait_sec` 只填实测的纯下载等待秒数；并发下载重叠只扣一次，与校验、读取重叠的时间不扣。缺少记录时保留原耗时，不估算。
  失败的剖分不填成功的输出时间，未成功入库或发布要分别记录，不能把完成剖分视为产物已发布。

用 [合成回归样例](../tests/test_scheduler_evidence.py) 检查数据格式即可，样例不是生产成绩。

## #51 生成隔离集群的 Worker 范围修改计划

脚本只接受已开启 Autoscaler v2 的 `ray.io/v1 RayCluster` JSON 快照，按目标集群 UID、
resourceVersion 和 Worker 组名生成带并发保护的 JSON Patch。它不调用 kubectl，也不应用配置；
只改 `minReplicas`、`maxReplicas` 和组级 `idleTimeoutSeconds`，不覆盖由 Autoscaler
管理的 `replicas`。本工具只处理本仓库目前使用的 Ray 2.55 旧式 `rayStartParams` 资源声明；若 Worker 组使用
覆盖它的顶层 `resources`，会拒绝生成补丁，不按错误资源计算。字段定义见
[KubeRay CRD 参考](https://docs.ray.io/en/latest/cluster/kubernetes/references/api.html#workergroupspec)。

先在**隔离的本地集群**核对节点可分配量、命名空间配额、节点选择/污点、其他 Worker 组与 Head
占用，再设这个 Worker 组独享的可承受上限；`--approved-group-pod-limit` 是你核对的上限，
脚本不会拿理论 CPU 代替实际 Pod 可调度性。当前期望 Worker 副本数比候选上限高时脚本拒绝生成计划。

```bash
# 这些值只示例 #49 的试验范围，换成你核对过的隔离环境参数。
kubectl --context <local-test> -n <test-ns> get raycluster <test-raycluster> -o json > ray-before.json
PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 cube_web/scripts/plan_kuberay_worker_range.py \
  ray-before.json --namespace <test-ns> --name <test-raycluster> --group <test-worker-group> \
  --minimum 2 --maximum 16 --idle-seconds 180 --approved-group-pod-limit 16 \
  --require-resource cube_partition_worker --patch-only > plan.json
kubectl --context <local-test> -n <test-ns> patch raycluster <test-raycluster> \
  --type=json --patch-file plan.json --dry-run=server -o yaml
```

dry-run 成功不证明扩缩容已生效。确认对象仍是隔离集群且队列没有其他业务后，再决定是否实际
应用；资源版本变化会导致 patch 失败，重新读取快照，不要删除并发检查后重试。回滚时用最新
快照和预先保存的旧字段（原本未设的字段需移除），先排空隔离工作，再执行 server dry-run。
始终保留 apply 前后的版本、Worker 实际领取任务和闲置缩回记录。

## #54 实体剖分的弹性局部性试验

只在隔离观察中同时设置 `CUBE_ENTITY_CAPACITY_REFRESH_SECONDS=5`、
`CUBE_ENTITY_ELASTIC_LOCALITY=1` 和测试节点对应的
`CUBE_ENTITY_PREFERRED_NODE_CIDRS`。未显式开启时保留原行为。
先选同一四波段场景，对比默认调度、原固定偏好和动态偏好；固定任务投递上限和缓存条件。
在近端 Worker 饱和时注册同样符合资源要求的远端 Worker。下一次容量刷新后，有空闲槽位的
近端优先；近端满时才给可用的远端节点软提示。当前没有可用节点或观测丢失时不固定到旧
节点，普通任务需求继续交给 Ray。动态模式在 Ray 2.55 上允许偏好节点变忙后溢出；
若 Ray 不支持这个选项就不加亲和限制，避免陈旧快照把新任务困在忙节点。
缩容只影响后续派发，不取消已有引用。

`ray_locality_hint_near`、`ray_locality_hint_spill` 和 `ray_locality_default` 是
Driver 的选择计数，**不是实际执行节点或性能结果**。用 Ray 实际任务/Worker 记录核对新
节点是否接活，另记缓存命中、MinIO 下载量、长尾和逐景结果一致性。此功能没给部署端写
节点地址，也不代替 #52 的多 Driver 全局预算。关闭 `CUBE_ENTITY_ELASTIC_LOCALITY`
后新 Job 回到原路径。

### #56 完整证据核对

加 `--require-extended` 时，再要求故障演练、同源正确性和资源峰值三组记录；此前的
基础 JSON 不会被误判成已完成全部验收。只核对你采集的 JSON，不会代替你注入故障、查询集群或
重新构造对照组。保留每个值的来源、采样窗口和原始日志，合成样例不能充当实测结果。

- `fault_runs`：`fault` 各一项 `dispatcher_restart`、`duplicate_claim`、`cancel`、
  `worker_exit`、`storage_unavailable`。填写 `injected_at`、`observed_until`、
  注入前已受理的 `accepted_task_ids`，只有取消案例填写精确的 `expected_cancelled_task_ids`，及逐项 `outcomes`：`task_id`、`terminal_at`、
  `status`、`successful_versions`、`publications`、`unreleased_reservations`、
  `ray_submission_ids`、`ray_terminal_at`、`reservation_released_at`。
  已投递任务应只出现同一 Ray submission ID（原始查询重复观察可保留），释放时间不早于
  Ray 和业务终态；未领取就取消的任务填空 ID 列表，不编造远端终态或释放时间。
  此版按单任务 Ray Job 验证，两个业务任务不可复用同一个 Ray ID；真实微批另用带分组映射的证据。
  少一条终态、重复发布或遗留预算均不通过。除了明确声明取消的任务，其余已受理任务都应恢复成功。
- `integrity_runs`：三类格网各一项，带同一个 `source_fingerprint`、和各自独立测速输出一致的 `output_fingerprint`，以及正的
  `compared_pixels`。同步在单景测速各格网记录 `output_fingerprint`（例如由确切版本标记生成）。从独立 SDK/对照结果与实测结果分别生成
  `expected_sha256` 和 `actual_sha256`，字段为 `grid_ids`、`indexes`、`objects`、
  `pixels`、`mask`。按同一规则排序和序列化；不要把对象键的命名空间、临时任务号或
  压缩元数据混进应该语义等价的摘要，也不要从同一个输出复制两份哈希。
- `load_resource_peaks`：10/50/100 各填 `target_scenes`、`samples`、
  `cpu_millicores_peak`、`worker_rss_bytes_peak`、`db_connections_peak`、
  `first_sample_at` 和 `last_sample_at`；采样窗口需覆盖该批已记录工作的提交与终态。
  CPU 单位为毫核，RSS 为字节；记录采样间隔（峰值是采样峰，不保证覆盖瞬时峰）。
