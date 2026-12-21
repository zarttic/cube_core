from __future__ import annotations

import re
from pathlib import Path
from typing import Protocol


class CarbonProductAdapter(Protocol):
    product_type: str
    aliases: tuple[str, ...]

    def supports_file(self, path: Path) -> bool:
        ...

    def load_observations(
        self,
        path: Path,
        max_observations: int | None = None,
        source_uri: str | None = None,
    ) -> list[object]:
        ...


class XCO2ProductAdapter:
    """Adapter for satellite point XCO2 products (OCO-2/OCO-3/GOSAT/TanSat)."""

    product_type = "xco2"
    aliases = (
        "xco2",
        "oco2",
        "oco2_lite",
        "oco2_l2",
        "oco2_xco2",
        "oco2_ltco2",
        "oco2_lite_fp",
        "oco2_l2fp",
        "oco3",
        "oco3_lite",
        "oco3_l2",
        "oco3_xco2",
        "oco3_ltco2",
        "oco3_lite_fp",
        "oco3_l2fp",
        "gosat",
        "gosat2",
        "gosat_xco2",
        "gosat2_xco2",
        "gosat_ocfp",
        "gosat2_srfp",
    )

    def supports_file(self, path: Path) -> bool:
        return path.suffix.lower() in {".jsonl", ".csv", ".nc", ".nc4", ".h5", ".hdf", ".hdf5"}

    def load_observations(
        self,
        path: Path,
        max_observations: int | None = None,
        source_uri: str | None = None,
    ) -> list[object]:
        from cube_split.partition.carbon import _load_xco2_observations_from_file

        return list(
            _load_xco2_observations_from_file(
                path,
                max_observations=max_observations,
                source_uri=source_uri,
            )
        )


class TanSatProductAdapter:
    """Adapter for TanSat XCO2 observation products."""

    product_type = "tansat"
    aliases = (
        "tansat",
        "tansat_xco2",
        "tansat_xco2_l2",
        "tansat_l2_xco2",
        "tansat_ocfp",
        "tansat_lite",
        "tansat_xco2_lite",
    )

    def supports_file(self, path: Path) -> bool:
        return path.suffix.lower() in {".jsonl", ".csv", ".nc", ".nc4", ".h5", ".hdf", ".hdf5"}

    def load_observations(
        self,
        path: Path,
        max_observations: int | None = None,
        source_uri: str | None = None,
    ) -> list[object]:
        from cube_split.partition.carbon import _load_tansat_observations_from_file

        return list(
            _load_tansat_observations_from_file(
                path,
                max_observations=max_observations,
                source_uri=source_uri,
            )
        )


class SIFProductAdapter:
    """Adapter for satellite point L2 solar-induced fluorescence products."""

    product_type = "sif"
    aliases = (
        "sif",
        "sif_l2",
        "tansat_sif",
        "tansat_sif_l2",
        "tansat_l2_sif",
        "oco2_sif",
        "oco2_sif_lite",
        "oco2_sif_l2",
        "oco2_l2_sif",
        "oco2_ltsif",
        "tropomi_sif",
        "tropomi_sif_l2",
        "tropomi_troposif",
        "troposif",
        "troposif_l2",
    )

    def supports_file(self, path: Path) -> bool:
        return path.suffix.lower() in {".nc", ".nc4", ".h5", ".hdf", ".hdf5", ".sif"}

    def load_observations(
        self,
        path: Path,
        max_observations: int | None = None,
        source_uri: str | None = None,
    ) -> list[object]:
        from cube_split.partition.carbon import _load_sif_observations_from_file

        return list(
            _load_sif_observations_from_file(
                path,
                max_observations=max_observations,
                source_uri=source_uri,
            )
        )


_ADAPTERS: tuple[CarbonProductAdapter, ...] = (
    XCO2ProductAdapter(),
    TanSatProductAdapter(),
    SIFProductAdapter(),
)


def supported_carbon_product_types() -> tuple[str, ...]:
    return tuple(adapter.product_type for adapter in _ADAPTERS)


def _normalize_product_key(value: str) -> str:
    # Ignore separators/whitespace so "OCO-3 Lite", "oco3_lite", and "OCO3" match.
    return re.sub(r"[^a-z0-9]+", "", str(value).strip().casefold())


def get_carbon_product_adapter(product_type: str) -> CarbonProductAdapter:
    normalized = _normalize_product_key(product_type)
    for adapter in _ADAPTERS:
        aliases = (adapter.product_type, *adapter.aliases)
        if normalized in {_normalize_product_key(alias) for alias in aliases}:
            return adapter
    raise ValueError(f"Unsupported carbon product_type: {product_type}")


def normalize_carbon_product_type(product_type: str) -> str:
    return get_carbon_product_adapter(product_type).product_type
