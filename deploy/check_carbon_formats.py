#!/usr/bin/env python3
"""碳数据格式自检：列出已支持的碳产品/扩展名，实测样例解析，并探测未覆盖格式。

用法：PYTHONPATH=cube_encoder:cube_split:cube_web python deploy/check_carbon_formats.py
"""
from __future__ import annotations

import glob
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for p in (ROOT / "cube_encoder", ROOT / "cube_split", ROOT / "cube_web"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from cube_split.partition.carbon import load_observations_from_file  # noqa: E402
from cube_split.partition.carbon_products import (  # noqa: E402
    get_carbon_product_adapter,
    supported_carbon_product_types,
)

CARBON_EXT = {".nc", ".nc4", ".h5", ".hdf", ".hdf5", ".sif", ".csv", ".jsonl"}


def _exts(product_type: str) -> set[str]:
    adapter = get_carbon_product_adapter(product_type)
    probe = [Path("/tmp/x" + e) for e in
             (".nc", ".nc4", ".h5", ".hdf", ".hdf5", ".sif", ".csv", ".jsonl", ".he5", ".grb2", ".zarr", ".parquet", ".tif")]
    return {p.suffix for p in probe if adapter.supports_file(p)}


def _probe(label: str, fn) -> None:
    try:
        out = fn()
        detail = f"OK: {out}"
    except Exception as exc:  # noqa: BLE001 - 自检脚本需要打印失败原因
        detail = f"REJECT: {type(exc).__name__}: {str(exc)[:120]}"
    print(f"  - {label:<34} {detail}")


def main() -> int:
    print("supported product types:", supported_carbon_product_types())
    for pt in supported_carbon_product_types():
        print(f"  {pt:<8} extensions: {sorted(_exts(pt))}")

    samples = sorted(glob.glob(str(ROOT / "cube_split" / "*.nc4")))
    print("\n样例实测:")
    if not samples:
        print("  (仓库内无 .nc4 样例，跳过)")
    for sample in samples[:3]:
        def _run(path=sample):
            obs = load_observations_from_file(Path(path), max_observations=None, product_type="xco2")
            first = obs[0]
            return (f"{len(obs)} observations, first={first.observation_id} "
                    f"{first.acq_time} lon={first.lon:.4f} lat={first.lat:.4f} xco2={first.xco2:.3f}")
        _probe(Path(sample).name[:34], _run)

    print("\n未覆盖格式探测（期望 REJECT）:")
    # 1) 网格化 L3/L4 二维场（lat/lon 网格 + XCO2 二维数组）
    grid_path = Path("/tmp/_gridded_l3.nc")

    def _make_gridded() -> Path:
        from netCDF4 import Dataset
        import numpy as np
        with Dataset(grid_path, "w") as ds:
            ds.createDimension("lat", 10)
            ds.createDimension("lon", 10)
            lat = ds.createVariable("lat", "f4", ("lat",)); lat[:] = np.linspace(30, 40, 10)
            lon = ds.createVariable("lon", "f4", ("lon",)); lon[:] = np.linspace(110, 120, 10)
            v = ds.createVariable("XCO2", "f4", ("lat", "lon")); v[:] = 415.0
        return grid_path

    if _make_gridded():
        _probe("网格化 L3/L4 NetCDF(2D XCO2)", lambda: len(
            load_observations_from_file(grid_path, product_type="xco2")))

    # 2) 纯文本/表格类产物的变体
    txt = Path("/tmp/_obs.txt"); txt.write_text("lon,lat,xco2\n116,39,415\n", encoding="utf-8")
    _probe("纯文本 .txt", lambda: len(load_observations_from_file(txt, product_type="xco2")))

    # 3) 常见但未注册的后缀
    for name in ("_probe.he5", "_probe.grb2", "_probe.zarr", "_probe.parquet"):
        _probe(f"后缀 {Path(name).suffix}", lambda n=name: len(
            load_observations_from_file(Path("/tmp" + n), product_type="xco2")))

    print("\n结论提示：碳产品适配器只认 xco2(OCO-2 类点观测) / tansat(TanSat XCO2) / sif(TanSat SIF L2)，"
          "全部要求“逐条观测(点)”结构；二维网格化 L3/L4、GRIB、Zarr、HDF-EOS5(.he5) 均未覆盖。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
