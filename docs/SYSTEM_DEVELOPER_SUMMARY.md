# 系统开发者工作总结

## 项目概述

本项目是遥感数据剖分管理系统，对卫星遥感数据（光学、雷达、碳卫星、信息产品）进行网格化剖分、质量检查、入库和发布。系统由两个核心子系统组成：

- **格网子系统**（cube_encoder）：网格编码 SDK，提供 geohash、mgrs、isea4h 三种生产网格的编码、覆盖、拓扑和时空编码能力
- **剖分子系统**（cube_split + cube_web）：分布式剖分执行引擎和 Web 管理平台，负责数据剖分、入库、质量检查和用户交互

数据流：模式导入 → 剖分运行 → 质量检查 → 入库 → 发布

---

## 一、格网子系统（cube_encoder）

### 1.1 职责

格网子系统是底层网格编码 SDK 和 API 提供方，负责：

- 将点、线、面、包围盒映射到离散网格单元
- 生成空间编码、时空（ST）编码，提供编码元数据操作（拓扑、几何）
- 不处理对象存储、索引、遥感对象管理、数据分发或缓存

### 1.2 生产网格类型

| 网格 | 层级范围 | 默认层级 | 剖分方式 | 说明 |
|------|----------|----------|----------|------|
| geohash | 1–12 | 4 | 逻辑 | Base32 geohash |
| mgrs | 0–5 | 1 | 逻辑 | 标准 UTM/UPS MGRS |
| isea4h | 1–6 | 6 | 实体 | 六边形网格，对齐 DGGRID v8.44 |

历史网格类型（s2、tile_matrix、plane_grid）已在 M1 重构中移除。

### 1.3 架构设计

- **SDK 接口**（CubeEncoderSDK）：稳定的公共门面，委托 GridService、TopologyService、CodeService
- **HTTP API**（FastAPI）：与 SDK 共享同一服务层，确保不会漂移
- **引擎注册表**：懒加载工厂模式，导入模块时不会为未使用的引擎付出导入成本
- **三种引擎**：GeohashEngine（纯 Python base32）、MgrsEngine（基于 mgrs 库）、Isea4hEngine（纯 Python DGGRID 对齐实现）

### 1.4 关键设计模式

- **LRU 缓存**：Geohash 解码 32K、MGRS 裁剪几何 8K、MGRS 域解码 32K、MGRS 域多边形 256、pyproj 变换器 256
- **反经线处理**：连续环归一化、相对经度偏移、世界边界裁剪、跨日界线 bbox 分裂
- **双路径 ISEA4H 覆盖**：小 AOI 用局部邻居游走，大 AOI 用 STRtree 索引（上限 20 万 cell）
- **线程安全 MGRS 解码**：通过 ctypes 直接 C 库绑定读取状态位掩码，避免警告过滤器竞态条件
- **基于固件的测试**：DGGRID 生成的权威向量作为测试基线，带 SHA-256 完整性校验

### 1.5 测试覆盖

19 个测试文件，覆盖：
- Geohash：已知向量、往返、反经线、极点、邻居、覆盖（相交/包含/最小）、边界接触排除
- MGRS：定位、bbox/几何、层级验证、覆盖、邻居、父子往返、紧凑 vs 完整覆盖、域边界（挪威/斯瓦尔巴例外）
- ISEA4H：极点定位、固件往返、覆盖、几何、邻居、父子、DGGRID 穷举向量检查、数学基础、确定性属性、环快速路径
- SDK 集成：跨三种网格类型的端到端门面测试
- 契约模型：精确网格类型、层级范围、历史字段拒绝
- 性能冒烟：13 个基准用例，阈值可配，导出 JSON 工件供 CI 趋势跟踪

---

## 二、剖分子系统（cube_split）

### 2.1 职责

剖分子系统是分区和入库工作流系统，基于格网 SDK 构建。核心职责：

- 输入解析、网格/窗口剖分行和实体瓦片生成
- 元数据/资产入库
- 质量检查
- AOI 回读

### 2.2 数据族剖分服务

| 数据族 | 剖分方式 | 说明 |
|--------|----------|------|
| 光学（Landsat/Sentinel-2/山东拼图） | 逻辑剖分 | 文件名解析 → 网格 cover → 逻辑索引行 |
| 雷达（Sentinel-1） | 逻辑剖分 | 雷达文件名解析 + 资产模式构建 |
| 碳卫星（OCO-2/TanSat） | 碳剖分 | NetCDF4/HDF5 加载 → 源切片并行剖分 |
| 信息产品 | 产品剖分 | 年度时间桶 + 产品命名规则 |

### 2.3 剖分记录合并窗口

- 一条剖分记录 = 一个剖分目标（数据集+场景+有效波段+资产校验和+网格类型）
- 同一目标在入库前的重复提交合并为同一条记录
- 剖分运行中返回 409（partition_run_in_progress），入库时关闭合并窗口
- 只有不同网格类型才创建不同记录；层级/覆盖范围变化是参数差异

### 2.4 性能优化

#### 逻辑行直写（65.6s → 7.8s）

**原流程**：先写 staging 表，再从 staging promote 到目标表。staging 表膨胀到 GB 级，promote 阶段占 80% 时间。

**优化方案**：每个 chunk 用 session 级 TEMP 表 + `INSERT ... WHERE NOT EXISTS` 直接写入目标表，省掉 staging 中间落地和二次扫描。用 `WHERE NOT EXISTS` 替代 `ON CONFLICT`（OpenGauss 不支持），配合唯一冲突重试保证幂等。

**效果**：360 万行写入从 65.6 秒压到 7.8 秒，12-36 并发下维持 33-46k 行/秒。

#### 实体瓦片流式读取（1.62GB → 422MB）

**原流程**：一次性把整幅影像读进内存再裁剪，几万乘几万像素的雷达场景直接吃满内存。

**优化方案**：按 `CUBE_ENTITY_READ_BLOCK_PIXELS`（默认 400 万像素）分块读取，每块读完后立即处理并释放，内存占用和影像总大小解耦，只跟 block 大小有关。

**效果**：34,025 × 15,457 像素雷达场景，峰值内存从 1.62GB 降到 422MB，输出文件字节级一致，零像素差异。

#### 分片自动规划

**原流程**：固定 1 度分片，全局 MGRS L0 请求产出 64,800 个分片、4,050 个 chunk 对象，每个 chunk 才 ~137 行。

**优化方案**：先估算总 cell 数，再按目标行数（2 万行/chunk）和最大 chunk 数（512）反推分片大小，保证每个 chunk 有足够行数且总数可控。

#### ST code 缓存

**原流程**：每个 band 都调一次 `generate_st_code`，4000 个 cell × 4 个 band = 1.6 万次调用。

**优化方案**：按 cell 维度缓存，同一个 cell 的 ST code 只算一次，4 个 band 共享。

**效果**：4000 cells × 4 bands 从 111ms 降到 27ms。

#### 单场景 10 秒目标

多环节叠加优化：
- Ray 任务体从 105MB 裁到 4.47MB（排除不需要的文件，Jobs API 100MiB 限制）
- 质量轮询间隔从 2.42s 降到 0.4s
- 同 group 内波段并行入库：geohash 入库 1.33s → 0.87s
- dispatch 循环批量从 100 提到 20
- 数据库维护：`fillfactor=80` + `VACUUM FULL` + `REINDEX`（154MB → 88MB）

**达成**：geohash L4（~35 cells）5.4-7.3s，mgrs L0（~9 cells）5.6-6.1s。

#### 其他优化

- **MGRS 几何缓存**：cover/geometry 1.4x 加速，解码从 25ms 降到 0.2ms
- **几何缓存**：入库时按格子维度缓存几何，避免重复 JSON 解析和 GeoJSON 序列化
- **格子几何批量获取**：一次查询获取所有格子几何，替代逐行 JOIN（1.8s → 0.01s for 70k 行）
- **MGRS 存储环简化**：边界保留时简化为 4 角（相对面积误差 ≤ 1e-4）
- **实体瓦片上传流水线**：ThreadPoolExecutor 有界在途上传（workers × 2）
- **Ray 流水线**：prepare_sources → process_groups 按 actor 流水线，一个 actor 完成立即提交处理任务

### 2.5 Ray/KubeRay 分布式集成

- 所有剖分类型（逻辑/实体/碳）使用 Ray actor 并行执行
- 异构 worker 组：`partition-workers`（1CPU/2Gi）和 `partition-workers-large`（1CPU/4Gi，实体任务）
- 源数据缓存：文件锁 + 身份验证（ETag + SHA-256）+ ENOSPC 处理
- 任务取消：PartitionCancelledError + check_cancelled 轮询 + cancel_ray_refs 强制取消
- 凭证注入：MinIO 凭证通过 runtime_env.env_vars 注入，从不放在任务参数中

### 2.6 质量检查

| 数据族 | 检查规则 |
|--------|----------|
| 光学 | index_rows、index_schema、time_bucket、cell_bbox、logical_duplicates、asset_readability、cog_crs、window_bounds、pixel_sample |
| 雷达 | 复用光学检查，data_type=radar |
| 产品 | 光学检查 + product_years 验证 |
| 碳 | carbon_rows、carbon_schema、time_bucket、carbon_coordinates、xco2/sif range、carbon_quality_flag、carbon_duplicates、carbon_footprint |

### 2.7 测试覆盖

22 个测试文件，覆盖：
- Ray 剖分核心：文件名解析（Landsat/Sentinel-1/2/山东/通用 TIF）、网格任务构建、COG 缓存
- 逻辑剖分：Ray 运行时环境、分片、actor 分配、并行解析、取消
- 实体剖分：瓦片生成（精确/bbox 裁剪）、MinIO 上传、Postgres 元数据
- 逻辑分片：auto/legacy 模式、chunk 预算、并行下限、格子对齐
- 逻辑行直写：FK 顺序、TEMP 表、唯一冲突重试
- 入库：原始资产、cube facts、质量规则、MinIO 上传、Postgres/SQLite 后端
- 碳剖分：配置默认值、后端解析、worker 数量、chunk 大小、源切片
- 管理入库：raster/entity/product/carbon 分发、MinIO 验证、目标验证
- 质量检查：光学/雷达/碳/产品
- AOI 读取、格子几何迁移、实体覆盖验证

---

## 三、Web 管理平台（cube_web）

### 3.1 架构

- **后端**：FastAPI + uvicorn，端口 50039，Python 3.11+，psycopg（PostgreSQL 兼容）连接 OpenGauss
- **前端**：Vue 3 + Vite + Pinia + Element Plus，端口 50040
- **依赖**：cube_encoder（网格定位/覆盖/拓扑/ST 编码）、cube_split（剖分/入库/质量执行）

### 3.2 核心功能模块

#### 分区管理
- 分区提交/取消/重试/终止
- 模式导入
- 合并窗口（同一目标重复提交合并为一条记录）
- 容器限制（worker_container_limit：0=系统默认，N=限制 Ray worker pod 数）

#### 质量系统
- 14 条规则（8 强制 + 6 可选），按数据族适用性区分
- 规则快照在质量运行时创建（版本化、不可变）
- 状态归约：pass > warn > fail > error
- 质量导出：CSV/JSON 流式导出，XLSX 工作簿（成功/失败分 sheet）
- 质量→入库桥接：质量通过/警告后创建入库运行，幂等键防重

#### 数据管理
- 数据集 CRUD、元数据编辑、资产 URI/校验和更新
- 场景重分配、角色可见性
- 发布/归档/删除
- 异步数据集删除（进度跟踪）

#### 入库管理
- 入库运行列表/详情/重试/取消
- 采集入库、手动入库

#### 前端页面
- 分区页面：网格参数（类型、层级、容器限制）、地图预览、碳足迹预览、数据集选择
- 质量页面：批次列表、质量运行轮询、规则目录、错误导出
- 数据管理页面：数据集和入库运行 tab
- 编码页面：网格编码工具

### 3.3 OpenGauss 持久化

- 连接：psycopg，DSN 从环境变量解析
- 连接池：_PostgresPool
- Schema：migrate_scene_domain.py 管理
- 事务：FOR UPDATE / FOR KEY SHARE 锁，FOR UPDATE SKIP LOCKED worker 认领
- Outbox 模式：分区完成写 outbox → 质量分发认领 → 质量执行 → 入库
- JSONB：规则快照、溯源、属性、上下文

### 3.4 测试覆盖

50+ 后端测试文件 + 24 前端单元测试 spec + E2E 测试：
- 应用工厂、健康检查、中间件
- 分区服务、工作流、任务存储、域存储、数据集运行器
- 质量仓库、质量 worker、质量规则、质量契约、质量导出、质量入库桥接
- 入库服务、入库 worker、入库 API
- 数据集管理 API、数据集删除、删除 worker
- 场景 API、场景仓库、场景域模式
- 网格预览、预览限制
- 访问日志、客户端错误报告
- 数据库连接池、Ray 任务提交
- 性能验收、正式运行时

---

## 四、测试策略

### 4.1 测试命令

```bash
# 全量跨包回归
PYTHONPATH=cube_encoder:cube_split:cube_web python3.11 -m pytest

# Web 测试
cd cube_web && PYTHONPATH=../cube_encoder:../cube_split:. python3.11 -m pytest tests

# 前端单元测试
cd cube_web/frontend && npm run test:unit

# 前端构建
cd cube_web/frontend && npm run build
```

### 4.2 测试门状态

- 跨包 pytest：904 通过
- OpenGauss 质量仓库：10 通过
- 前端单元：126 通过
- 前端构建：通过

### 4.3 E2E 测试

1. **全链路测试**：Playwright 无头浏览器，覆盖 4 种数据类型（光学/雷达/产品/碳），API 响应从 MinIO 后端固件清单模拟
2. **真实系统测试**：无路由模拟，覆盖分区页面、数据管理、质量页面、入库模块

---

## 五、关键设计决策

1. **分区记录合并窗口**：同一 dataset+scene+band+checksum+grid_type 的重复提交合并为一条记录，ingest 时关闭窗口
2. **数据集身份模式**：legacy（默认）vs name（按标题+类型复用 ID）
3. **源数据已是 COG**：剖分路径不再转换 COG，缓存源 COG 原样使用
4. **生产 Ray 用 KubeRay**：裸金属 Ray 已废弃
5. **OLAP 评估结论**：不推荐 StarRocks 全量迁移，保持 OpenGauss 为系统记录

---

## 六、基础设施

- **OpenGauss**：4 节点集群，当前拓扑 1 主 + 2 备
- **MinIO**：4 节点分布式对象存储集群
- **KubeRay**：kuberay-system/cube-partition RayCluster，head pod 无计算，两个 worker 组（partition-workers max 14 + partition-workers-large max 5）

---

## 七、可观测性

- 剖分阶段级计时指标（TimingRecorder）
- OpenTelemetry 风格 span 上报（TileProbeMetric）
- 结构化日志（stdlib，幂等设置，Ray worker 设置钩子）
