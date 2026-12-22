from __future__ import annotations

from collections.abc import Iterable
from hashlib import sha256
from typing import Any, Literal

from cube_split.partition.carbon_products import normalize_carbon_product_type
from grid_core.app.core.enums import GridType as EncoderGridType
from grid_core.app.models.request import validate_requested_grid_level
from pydantic import AnyUrl, BaseModel, ConfigDict, Field, field_validator, model_validator

GridType = Literal["geohash", "mgrs", "isea4h"]
PartitionMethod = Literal["logical", "entity"]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class SourceAssetInput(StrictModel):
    source_asset_id: str = Field(min_length=1)
    cog_uri: AnyUrl | None = None
    source_uri: AnyUrl | None = None
    source_kind: Literal["cog", "raw"] = "cog"
    source_format: Literal["cog", "netcdf", "hdf5", "sif"] = "cog"
    checksum: str = Field(pattern=r"^[0-9a-f]{64}$")
    bbox: tuple[float, float, float, float] | None = None
    crs: str | None = Field(default=None, min_length=1)
    time_start: str
    time_end: str
    attributes: dict[str, Any] = Field(default_factory=dict)

    @field_validator("cog_uri", "source_uri")
    @classmethod
    def require_s3_uri(cls, value: AnyUrl | None) -> AnyUrl | None:
        if value is not None and value.scheme != "s3":
            raise ValueError("source asset URIs must use s3://")
        return value


class BandInput(StrictModel):
    source_asset_id: str = Field(min_length=1)
    band_code: str = Field(min_length=1)
    band_name: str = Field(min_length=1)
    band_type: Literal["spectral", "polarization", "variable"]
    unit: str | None = None
    display_order: int = Field(ge=0)
    attributes: dict[str, Any] = Field(default_factory=dict)


class DatasetPartitionConfig(StrictModel):
    """Optional dataset settings for a normalized partition batch.

    Missing fields inherit the batch-level strict request configuration.  The
    resolved combination is validated by ``resolve_dataset_partition``. Grid
    Each normalized dataset can select its own valid grid configuration.
    """

    grid_type: GridType | None = None
    requested_grid_level: int | None = None
    partition_method: PartitionMethod | None = None
    cover_mode: Literal["intersect", "contain", "minimal"] | None = None
    time_granularity: Literal["second", "minute", "hour", "day", "month"] | None = None
    max_cells_per_asset: int | None = Field(default=None, ge=0)
    max_observations: int | None = Field(default=None, ge=1)


class DatasetInput(StrictModel):
    selection_id: str | None = Field(default=None, min_length=1)
    dataset_id: str = Field(min_length=1)
    dataset_code: str = Field(min_length=1)
    dataset_title: str = Field(min_length=1)
    data_type: Literal["optical", "radar", "product", "carbon"]
    product_type: str | None = None
    assets: tuple[SourceAssetInput, ...] = Field(min_length=1)
    bands: tuple[BandInput, ...] = Field(min_length=1)
    attributes: dict[str, Any] = Field(default_factory=dict)
    partition: DatasetPartitionConfig | None = None

    @model_validator(mode="after")
    def bands_reference_assets(self) -> "DatasetInput":
        normalized_product_type = self.product_type
        asset_ids = {asset.source_asset_id for asset in self.assets}
        unknown = sorted({band.source_asset_id for band in self.bands} - asset_ids)
        if unknown:
            raise ValueError(f"bands reference unknown source assets: {unknown}")
        for asset in self.assets:
            if self.data_type == "carbon":
                try:
                    normalized_product_type = normalize_carbon_product_type(self.product_type or "xco2")
                except ValueError as exc:
                    raise ValueError(str(exc)) from exc
                if asset.cog_uri is not None or asset.source_uri is None:
                    raise ValueError("carbon assets require source_uri and must not use cog_uri")
                if asset.source_kind != "raw" or asset.source_format not in {"netcdf", "hdf5", "sif"}:
                    raise ValueError("carbon assets require source_kind=raw and source_format netcdf, hdf5, or sif")
                suffix = asset.source_uri.path.lower()
                allowed = {
                    "netcdf": (".nc", ".nc4"),
                    "hdf5": (".h5", ".hdf", ".hdf5"),
                    "sif": (".sif",),
                }[asset.source_format]
                if not suffix.endswith(allowed):
                    raise ValueError(f"carbon source_uri does not match source_format={asset.source_format}")
            elif asset.source_kind != "cog" or asset.source_format != "cog" or asset.cog_uri is None or asset.source_uri is not None:
                raise ValueError("non-carbon assets require cog_uri with source_format=cog")
            elif asset.bbox is None or asset.crs is None:
                raise ValueError("non-carbon COG assets require bbox and crs")
        if self.data_type != "carbon" and self.partition is not None and self.partition.max_observations is not None:
            raise ValueError("max_observations is only valid for carbon datasets")
        if normalized_product_type != self.product_type:
            return self.model_copy(update={"product_type": normalized_product_type})
        return self


class StrictPartitionRequest(StrictModel):
    batch_id: str = Field(min_length=1)
    grid_type: GridType
    requested_grid_level: int
    partition_method: PartitionMethod
    worker_container_limit: int = Field(
        default=0,
        description="本次剖分任务最多使用的 KubeRay Worker 数量，0 表示按系统默认值运行",
    )
    cover_mode: Literal["intersect", "contain", "minimal"] = "intersect"
    time_granularity: Literal["second", "minute", "hour", "day", "month"] = "day"
    max_cells_per_asset: int = Field(default=0, ge=0)
    datasets: tuple[DatasetInput, ...] = Field(min_length=1)

    @field_validator("worker_container_limit")
    @classmethod
    def validate_worker_container_limit(cls, value: int) -> int:
        if value < 0:
            raise ValueError("容器数量必须是大于等于 0 的整数，0 表示按系统默认值运行")
        return value

    @model_validator(mode="after")
    def validate_grid_contract(self) -> "StrictPartitionRequest":
        validate_requested_grid_level(EncoderGridType(self.grid_type), self.requested_grid_level)
        if self.grid_type != "isea4h":
            validate_partition_method(self.grid_type, self.partition_method)
        # ISEA4H rasters remain entity while carbon observations are always
        # logical on every grid; per-dataset resolution enforces the exact
        # method for the supplied data type.
        resolved = [
            resolve_dataset_partition(self, dataset)
            for dataset in self.datasets
        ]
        if (
            self.grid_type == "isea4h"
            and self.partition_method == "logical"
            and not any(
                partition.grid_type == "isea4h" and partition.partition_method == "logical"
                for partition in resolved
            )
        ):
            raise ValueError("partition_method must be entity for grid_type=isea4h")
        updates: dict[str, Any] = {}
        normalized_datasets: list[DatasetInput] = []
        datasets_changed = False
        for dataset, partition in zip(self.datasets, resolved, strict=True):
            override = dataset.partition
            if (
                override is not None
                and override.partition_method is not None
                and override.partition_method != partition.partition_method
            ):
                normalized_dataset = dataset.model_copy(
                    update={
                        "partition": override.model_copy(
                            update={"partition_method": partition.partition_method}
                        ),
                    }
                )
                normalized_datasets.append(normalized_dataset)
                datasets_changed = True
            else:
                normalized_datasets.append(dataset)
        if datasets_changed:
            updates["datasets"] = tuple(normalized_datasets)
        if (
            self.grid_type == "isea4h"
            and self.partition_method != "logical"
            and all(partition.partition_method == "logical" for partition in resolved)
        ):
            updates["partition_method"] = "logical"
        if updates:
            return self.model_copy(update=updates)
        return self


class OutputIdentity(StrictModel):
    dataset_id: str
    output_version: str
    source_asset_id: str
    band_code: str
    grid_type: GridType
    grid_level: int
    space_code: str
    topology_code: str | None = None
    time_bucket: str
    window_identity: str


class PartitionDatasetResult(StrictModel):
    dataset_id: str
    task_id: str
    output_version: str
    grid_type: GridType
    requested_grid_level: int
    partition_method: PartitionMethod
    execution_engine: str | None = None
    ray_parallelism: int | None = Field(default=None, ge=0)
    object_prefix: str
    tiles: tuple[dict[str, Any], ...]
    indexes: tuple[dict[str, Any], ...]
    grid_cells: tuple[dict[str, Any], ...]
    # Execution diagnostics are persisted with the managed task result, not
    # copied into normalized tile/index business tables.
    timings: dict[str, Any] = Field(default_factory=dict)
    # Logical Ray runs persist their rows as immutable MinIO chunks.  Keeping
    # only these descriptors in the result prevents the coordinator from
    # materialising a global grid in memory.
    chunks: tuple[dict[str, Any], ...] = ()
    # Complete set of immutable chunks the Ray plan promised to produce.  A
    # missing value marks a legacy result that predates chunk-plan validation.
    planned_chunk_ids: tuple[str, ...] | None = None

    @field_validator("planned_chunk_ids", mode="after")
    @classmethod
    def _validate_planned_chunk_ids(cls, value: tuple[str, ...] | None) -> tuple[str, ...] | None:
        if value is None:
            return None
        if any(not isinstance(item, str) or not item.strip() for item in value):
            raise ValueError("planned_chunk_ids entries must be non-empty strings")
        if len(set(value)) != len(value):
            raise ValueError("planned_chunk_ids must be unique")
        return value


def merge_planned_chunk_ids(results: Iterable[Any]) -> tuple[str, ...] | None:
    """Combine planned chunk ids across merged scene/band results.

    Legacy results carry ``None``.  Mixing a planned result with a legacy one
    would silently skip part of the plan, so it is rejected instead; when every
    result is legacy the merged result stays legacy as well.
    """
    items = list(results)
    if not items:
        return None
    values = [getattr(item, "planned_chunk_ids", None) if not isinstance(item, dict) else item.get("planned_chunk_ids") for item in items]
    if all(value is None for value in values):
        return None
    if any(value is None for value in values):
        raise ValueError("planned_chunk_ids cannot mix present and missing results")
    merged: list[str] = []
    seen: set[str] = set()
    for item in values:
        for raw in item:
            chunk_id = str(raw)
            if not chunk_id:
                raise ValueError("planned_chunk_ids entries must be non-empty strings")
            if chunk_id in seen:
                continue
            seen.add(chunk_id)
            merged.append(chunk_id)
    return tuple(merged)


def derive_partition_method(grid_type: GridType, data_type: str | None = None) -> PartitionMethod:
    if data_type == "carbon":
        return "logical"
    return "entity" if grid_type == "isea4h" else "logical"


def validate_partition_method(
    grid_type: GridType,
    supplied: PartitionMethod,
    data_type: str | None = None,
) -> PartitionMethod:
    derived = derive_partition_method(grid_type, data_type)
    if supplied == derived:
        return derived
    if data_type == "carbon" and grid_type == "isea4h" and supplied == "entity":
        # Older carbon requests and clients derive entity from ISEA4H.  Carbon
        # observations are always logical, so accept that legacy shape and
        # normalize the resolved contract to logical.
        return derived
    raise ValueError(f"partition_method must be {derived} for grid_type={grid_type}")


def group_datasets(request: StrictPartitionRequest) -> dict[str, DatasetInput]:
    grouped: dict[str, DatasetInput] = {}
    for dataset in request.datasets:
        key = dataset.selection_id or dataset.dataset_id
        if key in grouped:
            raise ValueError(f"duplicate dataset_id: {dataset.dataset_id}")
        grouped[key] = dataset
    return grouped


def resolve_dataset_partition(
    request: StrictPartitionRequest,
    dataset: DatasetInput,
) -> DatasetPartitionConfig:
    """Resolve and validate a dataset's effective partition settings."""
    override = dataset.partition
    resolved = DatasetPartitionConfig(
        grid_type=request.grid_type if override is None or override.grid_type is None else override.grid_type,
        requested_grid_level=(
            request.requested_grid_level
            if override is None or override.requested_grid_level is None
            else override.requested_grid_level
        ),
        partition_method=(
            request.partition_method
            if override is None or override.partition_method is None
            else override.partition_method
        ),
        cover_mode=request.cover_mode if override is None or override.cover_mode is None else override.cover_mode,
        time_granularity=(
            request.time_granularity
            if override is None or override.time_granularity is None
            else override.time_granularity
        ),
        max_cells_per_asset=0,
        max_observations=None if override is None else override.max_observations,
    )
    validate_requested_grid_level(EncoderGridType(resolved.grid_type), resolved.requested_grid_level)
    resolved = resolved.model_copy(
        update={
            "partition_method": validate_partition_method(
                resolved.grid_type, resolved.partition_method, dataset.data_type
            ),
        }
    )
    return resolved


def effective_dataset_request(request: StrictPartitionRequest, dataset: DatasetInput) -> StrictPartitionRequest:
    """Return the already-validated strict request effective for one dataset."""
    resolved = resolve_dataset_partition(request, dataset)
    return request.model_copy(
        update={
            "grid_type": resolved.grid_type,
            "requested_grid_level": resolved.requested_grid_level,
            "partition_method": resolved.partition_method,
            "cover_mode": resolved.cover_mode,
            "time_granularity": resolved.time_granularity,
            "max_cells_per_asset": resolved.max_cells_per_asset,
            "datasets": (dataset,),
        }
    )


def make_output_version(dataset_id: str, task_id: str) -> str:
    return sha256(f"{dataset_id}\0{task_id}".encode("utf-8")).hexdigest()[:32]


def make_output_id(identity: OutputIdentity) -> str:
    canonical = identity.model_dump_json(exclude_none=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def normalize_grid_topology_code(value: Any) -> str | None:
    """Match the stored normalized topology key (``coalesce(topology_code, '')``)."""
    if value is None:
        return None
    text = str(value)
    return None if text == "" else text


def make_grid_cell_output_id(
    *,
    dataset_id: str,
    output_version: str,
    grid_type: GridType,
    grid_level: int,
    space_code: str,
    topology_code: str | None,
) -> str:
    """Stable grid-cell id for one dataset version and canonical grid identity.

    Tiles and indexes are associated with grid cells only by
    ``(grid_type, grid_level, normalized_topology_code, space_code)``.  The cell
    output id must therefore depend on exactly that identity plus the version,
    never on the contributing source asset, band or observation slice.
    """
    return make_output_id(
        OutputIdentity(
            dataset_id=dataset_id,
            output_version=output_version,
            source_asset_id="_grid",
            band_code="_cell",
            grid_type=grid_type,
            grid_level=int(grid_level),
            space_code=space_code,
            topology_code=normalize_grid_topology_code(topology_code),
            time_bucket="_",
            window_identity="cell",
        )
    )
