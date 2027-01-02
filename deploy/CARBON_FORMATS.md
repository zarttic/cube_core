# 碳卫星数据格式支持矩阵（2026-11-20 实测，目标机 10.136.1.14）

自检脚本：`deploy/check_carbon_formats.py`（可直接重跑复核本文所有结论）。

## 1. 支持的碳产品类型

| product_type | 别名 | 文件白名单 | 结构要求 |
|---|---|---|---|
| `xco2` | `xco2` / `oco2_lite` / `oco2` | `.nc` `.nc4` `.h5` `.hdf` `.hdf5`（解析层另支持 `.csv` `.jsonl`） | 逐条观测（点），见 §2 |
| `tansat` | `tansat` / `tansat_xco2` | 同上 | 同 `xco2`，但解析出的 satellite 必须为 `TanSat`，否则报 `TanSat product requires TanSat observations` |
| `sif` | `sif` / `tansat_sif` / `tansat_sif_l2` | `.nc` `.nc4` `.h5` `.hdf` `.hdf5` `.sif` | TanSat L2 SIF 专用表结构，见 §2.3；**文件名必须含 8 位日期**（`YYYYMMDD`，可带上传时间戳前缀，取最后一段） |

## 2. 两种 NetCDF/HDF 点观测结构（`xco2` / `tansat`）

### 2.1 OCO-2 Lite 结构（优先匹配）
同时存在以下 8 个变量才走这个分支：

```
sounding_id, latitude, longitude, time,
xco2, xco2_quality_flag, vertex_latitude, vertex_longitude
```

- `sounding_id` 前 14 位按 `%Y%m%d%H%M%S` 解析为 UTC 采集时间，第 15 位若为数字作 0.1 秒位
- `vertex_latitude/longitude` 必须是 `[N,4]` 或 `[4,N]`，取 4 个角点作为 footprint
- 质量标志直接取 `xco2_quality_flag`
- 元数据标记：`metadata={"source_format":"oco2_lite_nc4"}`

### 2.2 通用点观测结构（fallback）
必需：`latitude|lat`、`longitude|lon`、`time`、`xco2|xco2_no_bias_correction`
可选：`xco2_quality_flag|quality_flag|retr_flag|qa_value`、`sounding_id|exposure_id|exposureID|observation_id`、`vertex_latitude|footprint_latitude|latitude_corners` + 对应 longitude
时间解析顺序：CF `units`（`num2date`，读 `calendar`）→ Unix 秒 → ISO 文本 → 14 位数字文本
卫星名推断：全局属性 `satellite|platform|platform_name|mission_name|sensor` → 文件名含 `oco`/`tansat` → 存在 `exposure_id` 判为 TanSat → 兜底 `OCO2`

### 2.3 TanSat SIF L2（`sif`）
必需 7 个变量：`Latitude`、`Longitude`、`Time`、`SIF_758nm`、`SIF_771nm`、`LatVertex`、`LongVertex`
- footprint 变量必须同为二维且某一维为 4（`[4,N]` 或 `[N,4]`）
- `Time` 视为当日秒数（0–86399），叠加文件名里的日期
- 观测值写进 `metadata.measurement_values`（`SIF_758nm` / `SIF_771nm`）与 `measurement_units`（默认 `mw/m^2/sr/nm`）
- 质量标志为 `None`（SIF 无 OCO 式 flag）

## 3. 本机实测结果

```
supported product types: ('xco2', 'tansat', 'sif')
样例 oco2_LtCO2_201231_B11014Ar_220729012824s(1).nc4
  → 145711 observations
  → 首条 2020123100010671 / 2020-12-31T00:01:06.7Z / lon -167.4129 / lat 41.1686 / xco2 417.384 ppm / qf 1
```

即：**OCO-2 Lite 的 `.nc4` 在本部署上可完整解析**（netCDF4 1.7.x 已装，AIO 读取）。

## 4. 未覆盖 / 不支持的格式（探针实测）

| 输入 | 实测结果 | 原因 | 影响 |
|---|---|---|---|
| 网格化 L3/L4 NetCDF（`lat/lon` 网格 + 二维 `XCO2`） | `REJECT: missing latitude/longitude/time/xco2` | 读取器按“逐条观测一维数组”实现，二维场无法展开成观测 | 网格化碳产品（如 L3 月合成、L4 同化）完全进不来，需先栅格化/展开 |
| `.he5`（HDF-EOS5，GOSAT/TROPOMI 常用） | `REJECT: Unsupported carbon xco2 input file` | 后缀白名单没有 `.he5`；且层次化 group 也不被通用读取覆盖 | GOSAT 系列、Sentinel-5P 产品无法接入 |
| OCO-2/3 L2 Standard（每波段 HDF5，变量位于 `/Retrieval` 组） | 解析层只查顶层变量 → 报缺 `xco2` | 通用读取不递归 group | 只有 Lite 产品可接，L2Std 需先用官方工具转 Lite/自制 |
| OCO-3 / GOSAT-2 / TROPOMI / 甲烷 CH4 / 其他柱浓度产品 | 无适配器（仅当变量名恰为 `xco2` 且顶层可读时才能“硬塞”） | 适配器只有 `xco2`/`tansat`/`sif` 三类，模型里只有 `xco2` 与 SIF 双波段两个测度 | 非 CO2 柱（CH4/CO/NO2）没有测度字段 |
| GRIB / GRIB2（`.grb`/`.grb2`） | `REJECT` | 无解码器 | 气象/同化场类产品不支持 |
| Zarr | `REJECT` | 无 | — |
| Parquet | `REJECT` | 无 | — |
| `.txt`/`.xlsx`/压缩包（`.zip`/`.tar.gz`） | `REJECT` | 无解压、无表格解析 | 需先转 CSV/JSONL 或解包 |
| CSV / JSONL | 解析层可读（`xco2`/`tansat` 支持），但**资产登记受限** | 数据库 CHECK：`source_format IN ('cog','netcdf','hdf5','sif')`，且 `source_kind='raw'` 只允许后三者 | 线上走“上传资产→剖分”链路时 CSV/JSONL 会被约束拒绝，只能离线/脚本级使用 |

## 5. 其他数据类型对照（同一套剖分链路）

| data_type | 支持的文件 | 说明 |
|---|---|---|
| `optical` | `.tif` `.tiff` | 走 COG 资产（`source_format=cog`，必须有 `cog_uri`）；非 GeoTIFF 的 NetCDF 光学产品不支持 |
| `radar` | `.dat` `.tif` `.tiff` | `.dat` 按雷达产品命名约定解析 |
| `product` | `.tif` `.tiff` | 与光学同源，按 `product` 家族元数据解析 |
| `carbon` | 见 §1–§2 | 点观测，逻辑剖分 |

碳相关质量规则（已启用，`/v1/quality/rules` 实测）：`carbon_schema`、`carbon_coordinates`、`carbon_xco2_range`、`carbon_sif_range`，另有通用 `index_schema`、`output_count_consistency`、`grid_method_agreement` 等共 14 条。

## 6. 若要补这些格式，改动点（给后续开发/agent 的定位）

1. `cube_split/cube_split/partition/carbon_products.py`：新增适配器类并加入 `_ADAPTERS`，`supports_file()` 里放白名单后缀（`.he5`、`.grb2` 等）。
2. `cube_split/cube_split/partition/carbon.py`：
   - 分层 HDF 产品需要递归 group 取 `xco2/latitude/longitude/time`；
   - 网格化 L3/L4 需要新增“二维场 → 观测序列”展开器（按网格中心或有效像元生成观测）；
   - 新测度（CH4 等）需扩展 `CarbonSatelliteObservation.measurement_values` 约定与 `carbon.py` 的质量规则字段。
3. `cube_web/cube_web/services/partition_domain_schema.py`：放宽 `partition_dataset_assets.source_format` 的 CHECK（新增如 `hdfeos5`、`gridded_netcdf`）。
4. `cube_web/cube_web/services/scene_contracts.py` / `scene_service.py`：上传侧文件白名单与 `data_type=carbon` 的校验。
5. 质量规则 `cube_split/cube_split/quality/carbon_quality.py` 增加对应校验（如网格产品需要 `grid_cell_count`、SIF 单位校验）。
