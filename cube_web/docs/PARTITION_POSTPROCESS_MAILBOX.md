# #55 单槽只读 Worker 与结果通道

Postprocess Job 的 entrypoint 只请求 1 CPU 和该次持久化许可中同名的 1 个 Worker 槽位。
entrypoint 本身执行只读计算，没有子 Ray task，没有打开数据库连接或写入成果表，
因此不能用这个入口做带子任务的 Driver。默认没有 Web 启动钩子。

- 控制器先从业务库核对任务、输出版本、选中资产／波段、认领代次和权限，生成规范 JSON
  manifest，保存精确 SHA-256。质量以同一已持久化规则版本分片，每个分片使用自己的稳定 Job；
  栅格入库将会参与同一个格元胜出选择的行放在一个有界快照里计算。
- 只放输入 JSON 和结果 JSON 到专用私有短生命周期前缀。Worker 获得同一显式 HTTPS host
  上的输入 GET 与结果 PUT，控制器单独保管结果 GET。权限限制到单一对象、单一操作和短时效。
  这些 URL 不是公开链接；Ray Dashboard／Jobs API 的管理员可能看到 runtime_env，
  不要将它用于共享控制面，不要打印 URL。启用私有控制面认证、隔离网络与桶生命周期。
  生产上线前应验证结果对象不可在终态核验后被改写（例如实际启用对象版本锁定）；当前测试未声称这个属性。
- 直接质检只使用单独配置的 `CUBE_POSTPROCESS_SOURCE_MINIO_ENDPOINT`、
  `_ACCESS_KEY`、`_SECRET_KEY`、`_BUCKET`。由隔离 Ray 镜像／Worker 挂载已有
  **只读**身份，使用 TLS，只允许清单所处的同一个源桶，不从 Web 发 DB 或源桶写入凭据。
  没有这些显式字段时直接质检失败，不读取分区服务备用凭据。直接栅格计算不需要打开源对象。
- 隔离自签 CA 必须经系统信任库或 `SSL_CERT_FILE` 提供给协调器和 Worker；邮箱客户端用
  `CUBE_WEB_POSTPROCESS_MAILBOX_REGION`（默认 `us-east-1`）固定区域，不额外授予桶区域查询权限。
- 控制器仅在从同一控制面收到身份、manifest SHA-256、能力和资源都一致的正向 SUCCEEDED Job
  回执后取结果，核对完整场景/波段输入范围和格元胜出者，再在授权业务事务中检查实时业务租约、
  已选质量、产出版本及波段、写入与回滚。终态失联不读结果，不认为作业退出，不归还活作业预算。
  结果绑定不是对 Worker 真实性的独立证明，实际像元、掩膜与回读仍需进行对照验收。

```bash
PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest -q \
  cube_web/tests/test_postprocess_mailbox.py cube_web/tests/test_quality_object_reader.py \
  cube_web/tests/test_ray_quality_compute.py cube_split/tests/test_managed_output_ingest.py
```

以上使用模拟 Ray 和内存邮箱检查真实入口请求形状、禁止回退到可变权限、正向终态和结果范围。
不访问真实对象桶、不启动 KubeRay；应在私有隔离集群用最小数据验证 1／2／4 个 Worker。
