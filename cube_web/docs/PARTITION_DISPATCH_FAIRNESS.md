# #53 剖分队列公平调度

这一步只开启**剖分 Driver 的公平领取**，不合并 Ray Job，也不改变 Web 授权或取消约定。
默认未启用。适用范围是同一隔离队列、走 #50 首次受理、受 #52 全局资源预算控制的剖分任务。
入队、获得资源预算、Ray 提交成功是三个不同的状态，不能把排队接受当成已经开跑。
公平从成功入队后开始。全局未结算上限仍在 Web 受理端先检查；队列装满会返回 HTTP 429，
其中单一账号已占满排队位也可能挡住新用户，此阶段没有按账号预留入队名额。

## 调度规则

- 领取使用数据库中已认证的 `requested_by`，不接受请求指定账号、优先级或权限指纹。任务类从
  严格剖分流程解析后的数据集执行契约取 `logical`／`entity`。混合 Driver 同时占两个类的
  硬上限，同一类包含多景也只占该类一个 Driver。优先级只能由运维设置；混合任务采用较低优先级。
- 用户和类目硬限制、全局 Driver 数与资源向量、更新轮次在同一数据库事务内处理。相同
  优先级下，同等软份额状态的账号按上次领取时间轮转，再按入队时间；未达到软份额的可领取
  类目优先于已达到软份额的同优先级类目。无此类竞争时可以借用闲置软份额，不突破硬上限。
- 等待一个 `promotion_seconds` 增一级；等待两个周期就按 FIFO 排在其他可领取候选之前。
  等待只影响排序，不会打破硬限、抢占旧作业或超发 CPU/内存/Worker 标签。软份额不是预留容量。
  两类不断交错满载时，混合任务必须等到两类同时有空位；等待补偿不保证它一定立即开工。
- 已预留任务（包括 Ray 回执不明、取消未确认、租约已过期）仍计入硬上限。协调者接管同一
  submission ID 和同一资源 grant，不更新时间轮次。对账与可领取的新请求都就绪时交替处理，
  即使轮询进程重启也不会只做一边。无法核实执行类目的旧排队项不会被公平模式投递；确认
  数据来源后按原受理规则结算，勿改请求体来绕过分类。
- 策略和资源配置不一致的新版轮询进程能对账，不能在旧预留还占位时用新策略派发。停止旧版
  轮询器、确认没有旧的直提入口后才启用：旧二进制不识别公平策略。账号轮次保存在数据库并
  跨重启保留；它不是新的账号目录或权限来源。

## 隔离启用与回退

在所有调度进程执行 [#50 隔离启动](PARTITION_DISPATCH_LOCAL_PROCESS.md) 的前置检查并设置
同一 #52 资源向量。示例 `cube_worker_slot` 必须是隔离 Ray Worker 实际声明的共用资源。

```bash
export CUBE_WEB_DISPATCH_MAX_ACTIVE=6
export CUBE_WEB_DISPATCH_RESOURCE_POLICY='{"capacity":{"cpu_millis":6000,"memory_mib":12288,"cube_worker_slot":6},"per_slot":{"cpu_millis":1000,"memory_mib":2048,"cube_worker_slot":1},"max_slots_per_driver":2}'
export CUBE_WEB_DISPATCH_FAIRNESS_POLICY='{"per_owner_limit":2,"class_limits":{"logical":4,"entity":3},"class_soft_shares":{"logical":2,"entity":1},"class_priorities":{"logical":0,"entity":1},"promotion_seconds":60}'
PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 \
  -m cube_web.jobs.partition_dispatch_scheduler --ack-isolated-scope
```

`class_limits` 必须同时声明两类；设为 0 会阻止该类及包含该类的混合请求获得新预留，
但不会拒绝 Web 入队。没有队列准入隔离或没有可用资源时，这不是保证开工时间的 SLA。
回退时先停止新受理，保持同一集群、存储和原策略处理到待处理队列及旧预留都已结算；
随后所有进程一起移除公平变量。若待对账的 Ray 状态不明确，不能删除预留或更换 Ray
控制平面；保持原配置继续查同一 submission ID。移除公平变量后，剖分的持久化队列会回到原调度顺序，
仍受已配置的 #52 资源上限约束。

## 本地验证

`CUBE_TEST_DISPATCH_DATABASE_DSN` 仅指向临时可丢弃的本地 PostgreSQL，测试使用独立 schema。
测试 Ray 用替身，不需要连接真实集群：

```bash
CUBE_TEST_DISPATCH_DATABASE_DSN='<local isolated PostgreSQL DSN>' \
  PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest -q \
  cube_web/tests/test_dispatch_fairness.py \
  cube_web/tests/test_partition_dispatch_fairness.py \
  cube_web/tests/test_partition_dispatch_scheduler.py \
  cube_web/tests/test_partition_dispatch_store.py \
  cube_web/tests/test_partition_dispatch_budget.py \
  cube_web/tests/test_deferred_scene_admission.py
```

预期并发领取无法超出任一账号或类目的硬上限；先到的大队列和小队列都能推进；重启和接管
不会重置账号轮次、提前退还上限或重复发放 grant；旧模式和旧表中已预留数据仍能继续对账。
本文只证明本地 PostgreSQL 事务和选择规则。真实 openGauss 兼容性、KubeRay 上两账号
混负载的 P95 等待与吞吐，以及大队列重载下持锁时长，仍须用隔离环境实测；本实现会读取
本次有资格的新排队项的类目元数据，不声称已对大队列性能调优。

## 微批尚未接入

现有隔离基础见 [#53 微批资格快照与建议清单](PARTITION_MICROBATCH_DEVELOPMENT.md)。

文件中的纯兼容判断不创建 Ray Job；只返回锚任务表示退回单独运行，不是一个可提交的微批。
接入前必须由服务端计算权限与执行契约指纹，只考虑
同一认证账号、同一单一类目、同优先级且同授权/输出契约；质检、入库或混合剖分不能拼进。
每景应保留原任务 ID、取消标记、结果和独立重试代次。隔离验收须比较逐景/微批的等待 P95、
吞吐、Driver 数和峰值资源，并验证取消一景不影响其他景；当前不报告微批收益。
