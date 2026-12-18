#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from cube_split import runtime_config
from cube_split.jobs.cancellation import PartitionCancelledError, cancel_ray_refs, check_cancelled, shutdown_ray_if_needed
from cube_split.jobs.ray_partition_core import (
    _group_tasks_for_local_processing,
    _prepare_task_rows_for_partitioning,
    build_grid_tasks_driver,
    build_manifest,
    create_unique_run_dir,
)
from cube_split.logging_config import apply_ray_logging_defaults, configure_logging, ray_logging_level

logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ray logical partition job for COG assets")
    parser.add_argument("--input-dir", default="data/landsat8", help="Input directory containing COG .TIF files")
    parser.add_argument(
        "--manifest-path",
        default="",
        help="Optional manifest file (.jsonl/.json) from ingest system; when set, input assets come from manifest rows.",
    )
    parser.add_argument(
        "--product-family",
        default="auto",
        help="Optical product family for filename parsing: auto, landsat, or sentinel2",
    )
    parser.add_argument("--output-dir", default="data/ray_output/logical_partition", help="Output directory")
    parser.add_argument("--grid-type", default="geohash", choices=["geohash", "mgrs"], help="Grid type")
    parser.add_argument("--grid-level", type=int, default=5, help="Grid level")
    parser.add_argument("--cover-mode", default="intersect", choices=["intersect", "contain", "minimal"], help="Cover mode")
    parser.add_argument("--time-granularity", default="day", choices=["year", "month", "day", "hour", "minute"], help="ST time code granularity")
    parser.add_argument("--max-cells-per-asset", type=int, default=0, help="Safety limit for cover cells per asset (0 disables)")
    parser.add_argument(
        "--ray-parallelism",
        type=int,
        default=0,
        help="Max number of Ray actors to use (0 means auto)",
    )
    parser.add_argument(
        "--ray-address",
        default=runtime_config.ray_address(),
        help="Ray address to connect (e.g. auto or ray://host:10001).",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=0,
        help="Number of asset groups per Ray task chunk (0 means auto)",
    )
    parser.add_argument(
        "--partition-backend",
        default="ray",
        choices=["auto", "ray", "thread"],
        help="Parallel backend for partition stage.",
    )
    parser.add_argument(
        "--partition-prefix-len",
        type=int,
        default=3,
        help="Prefix length of space_code used in grouping metadata",
    )
    parser.add_argument(
        "--sample-mean",
        action="store_true",
        help="Read per-window pixel values to compute sample_mean_band1",
    )
    parser.add_argument("--job-id", default="", help="Ingest job id; defaults to run directory name when ingest is enabled")
    parser.add_argument("--data-type", default="optical", choices=["optical", "radar"], help="Input data type")
    parser.add_argument("--dataset", default="optical_default", help="Dataset name used for metadata and object keys")
    parser.add_argument("--sensor", default="optical_mosaic", help="Sensor name used for metadata and object keys")
    parser.add_argument("--asset-version", default="v1", help="Raw asset version used for ingest")
    parser.add_argument("--cube-version", default="v1", help="Cube fact version used for ingest")
    parser.add_argument(
        "--quality-rule",
        default="best_quality_wins",
        choices=["best_quality_wins", "latest_wins"],
        help="Conflict resolution rule used during metadata ingest",
    )
    parser.add_argument(
        "--metadata-backend",
        default="postgres",
        choices=["none", "sqlite", "postgres"],
        help="Metadata backend. Set to postgres for end-to-end ingest after partitioning.",
    )
    parser.add_argument("--postgres-dsn", default=runtime_config.postgres_dsn(), help="PostgreSQL DSN when metadata-backend=postgres")
    parser.add_argument("--db-path", default="data/ingest/ingest.db", help="SQLite DB path when metadata-backend=sqlite")
    parser.add_argument(
        "--asset-storage-backend",
        default="minio",
        choices=["local", "minio"],
        help="Asset storage backend used during ingest",
    )
    parser.add_argument("--minio-endpoint", default=runtime_config.minio_settings().endpoint, help="MinIO endpoint host:port")
    parser.add_argument("--minio-access-key", default=runtime_config.minio_settings().access_key, help="MinIO access key")
    parser.add_argument("--minio-secret-key", default=runtime_config.minio_settings().secret_key, help="MinIO secret key")
    parser.add_argument("--minio-bucket", default=runtime_config.minio_settings().bucket, help="MinIO bucket name")
    parser.add_argument("--minio-prefix", default="cube/raw", help="MinIO object key prefix")
    parser.add_argument("--minio-secure", action="store_true", help="Use TLS for MinIO")
    return parser.parse_args()


def _chunk_tasks_for_ray(tasks: list[Any], chunk_size: int) -> list[list[Any]]:
    if chunk_size <= 0:
        raise ValueError("chunk_size must be > 0")
    return [tasks[idx : idx + chunk_size] for idx in range(0, len(tasks), chunk_size)]


def _resolve_ray_actor_parallelism(task_groups: list[list[dict]], requested_parallelism: int) -> int:
    parallelism = _resolve_ray_parallelism(len(task_groups), requested_parallelism)
    asset_count = len({str(group[0]["asset_path"]) for group in task_groups if group})
    return min(parallelism, max(1, asset_count))


def _chunk_task_groups_by_actor(
    task_groups: list[list[dict]],
    parallelism: int,
    chunk_size: int,
) -> list[list[list[list[dict]]]]:
    if parallelism <= 0:
        raise ValueError("parallelism must be > 0")
    buckets: list[list[list[dict]]] = [[] for _ in range(parallelism)]
    actor_by_asset: dict[str, int] = {}
    for group in task_groups:
        if not group:
            continue
        asset_path = str(group[0]["asset_path"])
        actor_idx = actor_by_asset.get(asset_path)
        if actor_idx is None:
            actor_idx = len(actor_by_asset) % parallelism
            actor_by_asset[asset_path] = actor_idx
        buckets[actor_idx].append(group)
    return [_chunk_tasks_for_ray(bucket, chunk_size) if bucket else [] for bucket in buckets]


def _resolve_ray_parallelism(task_group_count: int, requested_parallelism: int) -> int:
    if task_group_count <= 0:
        raise ValueError("task_group_count must be > 0")
    if requested_parallelism == 0:
        requested_parallelism = os.cpu_count() or 1
    if requested_parallelism < 0:
        raise ValueError("requested_parallelism must be >= 0")
    return max(1, min(task_group_count, requested_parallelism))


def _resolve_ray_chunk_size(task_group_count: int, parallelism: int, requested_chunk_size: int) -> int:
    if task_group_count <= 0:
        raise ValueError("task_group_count must be > 0")
    if parallelism <= 0:
        raise ValueError("parallelism must be > 0")
    if requested_chunk_size == 0:
        return max(1, task_group_count // max(1, parallelism * 2))
    if requested_chunk_size < 0:
        raise ValueError("requested_chunk_size must be >= 0")
    return requested_chunk_size


def _load_ray():
    try:
        import ray  # type: ignore
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "Ray is not installed. Install `ray` before running the Ray logical partition job."
        ) from exc
    return ray


def _ray_runtime_env_from_env() -> dict[str, Any] | None:
    raw = os.environ.get("RAY_RUNTIME_ENV_JSON", "").strip()
    if raw:
        loaded = json.loads(raw)
        if not isinstance(loaded, dict):
            raise ValueError("RAY_RUNTIME_ENV_JSON must decode to an object")
        return apply_ray_logging_defaults(loaded)

    project_root = Path(__file__).resolve().parents[3]
    env_vars = {
        "CUBE_PROJECT_ROOT": ".",
        "PYTHONPATH": ".:./cube_encoder:./cube_split:./cube_web",
    }
    source_cache_dir = os.environ.get("CUBE_SOURCE_CACHE_DIR", "").strip()
    if source_cache_dir:
        env_vars["CUBE_SOURCE_CACHE_DIR"] = source_cache_dir

    runtime_env: dict[str, Any] = {
        "working_dir": str(project_root),
        "excludes": [
            ".git/**",
            ".agents/**",
            ".cache/**",
            ".codegraph/**",
            ".codex/**",
            ".mypy_cache/**",
            ".ruff_cache/**",
            ".tmp/**",
            ".run/**",
            ".venv/**",
            "**/__pycache__/**",
            "**/.pytest_cache/**",
            "**/.ruff_cache/**",
            "**/build/**",
            "**/tests/**",
            "**/scripts/**",
            "**/*.md",
            "**/*.pyc",
            "**/*.pyi",
            ".claude/**",
            ".dggrid_src/**",
            "docs/**",
            "archive/**",
            "*.jpg",
            "cube_split/*.gz",
            "cube_split/*.nc4",
            "cube_split/data/**",
            "cube_split/data_tmp/**",
            "cube_split/test_output/**",
            "cube_split/results/**",
            "cube_web/frontend/node_modules/**",
            "cube_web/frontend/dist/**",
            "cube_web/frontend/test-results/**",
            "cube_web/frontend/playwright-report/**",
        ],
        "env_vars": env_vars,
    }
    return apply_ray_logging_defaults(runtime_env)


def _ray_runtime_env_for_init(runtime_env: dict[str, Any] | None) -> dict[str, Any] | None:
    """A Ray Job driver already owns its runtime environment."""
    if os.environ.get("CUBE_WEB_RAY_JOB_DRIVER") == "1":
        return None
    return runtime_env


def _ray_project_roots() -> list[str]:
    roots = [os.environ.get("CUBE_PROJECT_ROOT", ""), os.getcwd(), "/tmp/cube_project_ray_code"]
    return [root for root in roots if root]


def _prepend_sys_paths(paths: list[str]) -> None:
    import sys

    for path in reversed(paths):
        if os.path.isdir(path) and path not in sys.path:
            sys.path.insert(0, path)


def _ensure_ray_worker_project_paths() -> None:
    package_paths = [
        os.path.abspath(os.path.join(project_root, rel_path))
        for project_root in _ray_project_roots()
        for rel_path in ("", "cube_encoder", "cube_split", "cube_web")
    ]
    _prepend_sys_paths(package_paths)

    search_roots = [
        os.environ.get("RAY_RUNTIME_ENV_CREATE_WORKING_DIR", ""),
        "/tmp/ray/session_latest/runtime_resources/working_dir_files",
    ]
    for search_root in search_roots:
        if not search_root or not os.path.isdir(search_root):
            continue
        for dirpath, _, filenames in os.walk(search_root):
            if "entity_partition_job.py" not in filenames and "ray_partition_core.py" not in filenames:
                continue
            package_parent = os.path.abspath(os.path.join(dirpath, "..", ".."))
            _prepend_sys_paths([package_parent])


DEFAULT_PARTITION_WORKER_RESOURCE = "cube_partition_worker"


def _ray_node_resource_options(node_resource: str | None = None) -> dict[str, Any]:
    """Pin a task to the nodes that declare ``node_resource`` (any quantity wins)."""
    name = (node_resource or runtime_config.env_text("RAY_ACTOR_NODE_RESOURCE") or "").strip()
    if not name:
        return {}
    return {"resources": {name: 0.001}}


def _ray_actor_options_from_env() -> dict[str, Any]:
    return _ray_node_resource_options()


def _ray_partition_task_options(
    worker_container_limit: int | None = None,
    *,
    include_num_cpus: bool = True,
    node_resource: str | None = None,
) -> dict[str, Any]:
    """Use the fixed dispatch resource contract or the legacy optional Worker slot."""
    from cube_split.jobs.dispatch_limits import dispatch_worker_task_options

    managed = dispatch_worker_task_options()
    options: dict[str, Any] = {
        **({"num_cpus": 1} if include_num_cpus else {}),
        **_ray_node_resource_options(node_resource),
    }
    try:
        configured_limit = int(worker_container_limit or 0)
    except (TypeError, ValueError):
        configured_limit = 0
    resources = dict(options.get("resources") or {})
    if configured_limit > 0:
        resource_name = runtime_config.env_text(
            "CUBE_WEB_RAY_WORKER_RESOURCE",
            DEFAULT_PARTITION_WORKER_RESOURCE,
        ) or DEFAULT_PARTITION_WORKER_RESOURCE
        resources[resource_name] = 1
    if managed is not None:
        # The metered Worker slot is mandatory even without an explicit user
        # cap. Retain other placement constraints (e.g. a larger Worker group);
        # they can narrow the set of eligible Workers but not relax it.
        options["num_cpus"] = 1
        resources.update(managed["resources"])
    if resources:
        options["resources"] = resources
    return options


def _should_run_ingest(args: argparse.Namespace) -> bool:
    explicit = getattr(args, "ingest_enabled", None)
    if explicit is not None:
        return bool(explicit)
    metadata_backend = str(getattr(args, "metadata_backend", "none") or "none")
    return metadata_backend in {"sqlite", "postgres"}


def _run_partition_ingest(args: argparse.Namespace, run_dir: Path) -> dict[str, Any]:
    metadata_backend = str(getattr(args, "metadata_backend", "none") or "none")
    if metadata_backend not in {"sqlite", "postgres"}:
        raise ValueError("metadata_backend must be sqlite or postgres when ingest is enabled")

    from cube_split.ingest.ray_ingest_job import run_ingest

    ingest_args = argparse.Namespace(**vars(args))
    ingest_args.run_dir = str(run_dir)
    ingest_args.job_id = str(getattr(args, "job_id", "") or "").strip() or run_dir.name
    return run_ingest(ingest_args)


def run_logical_partition(args: argparse.Namespace) -> dict[str, Any]:
    check_cancelled(args)
    for key in ("SPARK_HOME", "SPARK_CONF_DIR", "HADOOP_CONF_DIR", "YARN_CONF_DIR"):
        os.environ.pop(key, None)

    input_dir = Path(args.input_dir)
    output_dir = Path(args.output_dir)
    if not input_dir.exists():
        raise FileNotFoundError(f"Input directory not found: {input_dir}")
    grid_type = str(getattr(args, "grid_type", "geohash") or "").strip().lower()
    if grid_type not in {"geohash", "mgrs"}:
        raise ValueError("grid_type must be one of: geohash, mgrs")
    args.grid_type = grid_type
    backend_requested = args.partition_backend
    if backend_requested == "auto":
        backend = "ray" if args.ray_address else "thread"
    else:
        backend = backend_requested
    source_assets = build_manifest(
        input_dir,
        product_family=args.product_family,
        data_type=str(getattr(args, "data_type", "optical") or "optical"),
        manifest_path=(Path(args.manifest_path) if args.manifest_path else None),
    )
    if not source_assets:
        data_type = str(getattr(args, "data_type", "optical") or "optical")
        suffix_hint = ".dat/.TIF" if data_type == "radar" else ".TIF"
        raise RuntimeError(f"No {suffix_hint} assets found under: {input_dir}")
    check_cancelled(args)

    assets = source_assets
    check_cancelled(args)

    grid_tasks = build_grid_tasks_driver(
        assets=assets,
        grid_type=args.grid_type,
        grid_level=args.grid_level,
        cover_mode=args.cover_mode,
        max_cells_per_asset=0,
    )
    if not grid_tasks:
        raise RuntimeError(
            "No grid tasks produced for input assets; check grid_type/grid_level/cover_mode or source extent"
        )
    task_rows = _prepare_task_rows_for_partitioning(
        grid_tasks,
        partition_prefix_len=args.partition_prefix_len,
        time_granularity=args.time_granularity,
    )
    grouped_tasks = _group_tasks_for_local_processing(task_rows, split_by_space_prefix=(backend == "ray"))
    if not grouped_tasks:
        raise RuntimeError("No partition task groups produced after task preparation")
    if backend == "ray":
        parallelism = _resolve_ray_actor_parallelism(grouped_tasks, args.ray_parallelism)
    else:
        parallelism = _resolve_ray_parallelism(len(grouped_tasks), args.ray_parallelism)
    chunk_size = _resolve_ray_chunk_size(len(grouped_tasks), parallelism, args.chunk_size)
    task_chunks = _chunk_tasks_for_ray(grouped_tasks, chunk_size)
    task_chunks_by_actor = _chunk_task_groups_by_actor(grouped_tasks, parallelism, chunk_size) if backend == "ray" else []
    check_cancelled(args)

    run_dir = create_unique_run_dir(output_dir)
    rows_path = run_dir / "index_rows.jsonl"
    report_path = run_dir / "job_report.json"

    include_sample_mean = bool(args.sample_mean)
    out_rows: list[dict] = []
    ray = None
    ray_already_initialized = False
    try:
        if backend == "ray":
            ray = _load_ray()
            runtime_env = _ray_runtime_env_from_env()
            runtime_env = _ray_runtime_env_for_init(runtime_env)
            ray_already_initialized = bool(getattr(ray, "is_initialized", lambda: False)())
            if args.ray_address:
                try:
                    ray.init(
                        address=args.ray_address,
                        ignore_reinit_error=True,
                        include_dashboard=False,
                        logging_level=ray_logging_level(),
                        runtime_env=runtime_env,
                    )
                except Exception:
                    if args.ray_address != "auto":
                        raise
                    ray.init(
                        ignore_reinit_error=True,
                        include_dashboard=False,
                        logging_level=ray_logging_level(),
                        runtime_env=runtime_env,
                    )
            else:
                ray.init(
                    ignore_reinit_error=True,
                    include_dashboard=False,
                    logging_level=ray_logging_level(),
                    runtime_env=runtime_env,
                )
                logger.info("ray.initialized address=%s", args.ray_address or "auto")
                logger.info("ray.initialized address=%s", args.ray_address or "auto")
            @ray.remote
            class AssetTaskProcessor:
                def process_groups(
                    self,
                    task_groups: list[list[dict]],
                    time_granularity: str,
                    include_sample_mean: bool,
                    source_options_value: dict[str, Any],
                ) -> list[dict[str, Any]]:
                    import os
                    from pathlib import Path

                    _prepend_sys_paths(
                        [
                            os.path.abspath(os.path.join(project_root, rel_path))
                            for project_root in _ray_project_roots()
                            for rel_path in ("", "cube_encoder", "cube_split", "cube_web")
                        ]
                    )

                    from cube_split.jobs.ray_partition_core import (
                        _prepare_actor_source_groups,
                        _process_local_task_group,
                    )

                    env_options = dict(source_options_value)
                    if env_options.get("endpoint"):
                        os.environ["CUBE_WEB_MINIO_ENDPOINT"] = str(env_options["endpoint"])
                    if env_options.get("access_key"):
                        os.environ["CUBE_WEB_MINIO_ACCESS_KEY"] = str(env_options["access_key"])
                    if env_options.get("secret_key"):
                        os.environ["CUBE_WEB_MINIO_SECRET_KEY"] = str(env_options["secret_key"])

                    prepared_groups = _prepare_actor_source_groups(
                        task_groups,
                        cache_dir=Path("/tmp/cube_split_source_cache") / f"ray_worker_{os.getpid()}",
                        source_options=source_options_value,
                    )
                    prepared_rows = [row for group in prepared_groups for row in group]
                    return _process_local_task_group(
                        prepared_rows,
                        time_granularity,
                        include_sample_mean=include_sample_mean,
                    )

            actor_cls = AssetTaskProcessor.options(**_ray_actor_options_from_env())
            actors = [actor_cls.remote() for _ in range(parallelism)]
            minio_options = {
                "endpoint": str(getattr(args, "minio_endpoint", "")),
                "access_key": str(getattr(args, "minio_access_key", "")),
                "secret_key": str(getattr(args, "minio_secret_key", "")),
                "secure": bool(getattr(args, "minio_secure", False)),
            }

            def submit_chunk(actor_idx: int, chunk_idx: int):
                return actors[actor_idx].process_groups.remote(
                    task_chunks_by_actor[actor_idx][chunk_idx],
                    args.time_granularity,
                    include_sample_mean,
                    {
                        **minio_options,
                        "bucket": str(getattr(args, "minio_bucket", "")),
                    },
                )

            pending = []
            pending_actor_by_ref: dict[Any, int] = {}
            try:
                next_chunk_by_actor = [0 for _ in range(parallelism)]
                for actor_idx, actor_chunks in enumerate(task_chunks_by_actor):
                    if not actor_chunks:
                        continue
                    check_cancelled(args)
                    ref = submit_chunk(actor_idx, 0)
                    pending.append(ref)
                    pending_actor_by_ref[ref] = actor_idx
                    next_chunk_by_actor[actor_idx] = 1
                while pending:
                    check_cancelled(args)
                    ready, pending = ray.wait(pending, num_returns=1, timeout=1.0)
                    if not ready:
                        continue
                    for ready_ref in ready:
                        actor_idx = pending_actor_by_ref.pop(ready_ref)
                        result = ray.get(ready_ref)
                        out_rows.extend(result)
                        if next_chunk_by_actor[actor_idx] < len(task_chunks_by_actor[actor_idx]):
                            check_cancelled(args)
                            ref = submit_chunk(actor_idx, next_chunk_by_actor[actor_idx])
                            pending.append(ref)
                            pending_actor_by_ref[ref] = actor_idx
                            next_chunk_by_actor[actor_idx] += 1
            except PartitionCancelledError:
                cancel_ray_refs(ray, pending)
                raise
            except Exception:
                cancel_ray_refs(ray, pending)
                raise
        else:
            from cube_split.jobs.ray_partition_core import _process_local_task_group

            def process_chunk(chunk: list[list[dict]]) -> list[dict]:
                rows = [row for group in chunk for row in group]
                return _process_local_task_group(rows, args.time_granularity, include_sample_mean=include_sample_mean)

            with ThreadPoolExecutor(max_workers=parallelism) as pool:
                for rows in pool.map(process_chunk, task_chunks):
                    check_cancelled(args)
                    out_rows.extend(rows)
    finally:
        if backend == "ray" and ray is not None:
            shutdown_ray_if_needed(ray, ray_already_initialized)
    check_cancelled(args)
    run_dir.mkdir(parents=True, exist_ok=True)
    with rows_path.open("w", encoding="utf-8") as fh:
        for row in out_rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    total_rows = len(out_rows)
    distinct_space_codes = len({row["space_code"] for row in out_rows})
    distinct_st_codes = len({row["st_code"] for row in out_rows})
    rows_by_band: dict[str, int] = {}
    for row in out_rows:
        rows_by_band[row["band"]] = rows_by_band.get(row["band"], 0) + 1

    ingest_enabled = _should_run_ingest(args)
    ingest_stats: dict[str, Any] | None = None
    if ingest_enabled:
        check_cancelled(args)
        ingest_stats = _run_partition_ingest(args, run_dir)

    report = {
        "run_dir": str(run_dir.resolve()),
        "input_dir": str(input_dir.resolve()),
        "source_asset_count": len(source_assets),
        "asset_count": len(assets),
        "data_type": str(getattr(args, "data_type", "optical") or "optical"),
        "product_family": args.product_family,
        "grid_task_count": len(grid_tasks),
        "grid_type": args.grid_type,
        "grid_level": args.grid_level,
        "cover_mode": args.cover_mode,
        "execution_engine": backend,
        "partition_backend_requested": backend_requested,
        "partition_backend_used": backend,
        "time_granularity": args.time_granularity,
        "partition_prefix_len": max(1, int(args.partition_prefix_len)),
        "total_index_rows": int(total_rows),
        "distinct_space_codes": int(distinct_space_codes),
        "distinct_st_codes": int(distinct_st_codes),
        "rows_by_band": rows_by_band,
        "ray_parallelism": parallelism,
        "ray_address": args.ray_address,
        "chunk_size": chunk_size,
        "sample_mean_enabled": include_sample_mean,
        "ingest_enabled": ingest_enabled,
        "ingest_stats": ingest_stats,
        "metadata_backend": str(getattr(args, "metadata_backend", "none") or "none"),
        "asset_storage_backend": str(getattr(args, "asset_storage_backend", "local") or "local"),
        "dataset": str(getattr(args, "dataset", "")),
        "sensor": str(getattr(args, "sensor", "")),
        "asset_version": str(getattr(args, "asset_version", "")),
        "cube_version": str(getattr(args, "cube_version", "")),
        "minio_bucket": str(getattr(args, "minio_bucket", "")) if str(getattr(args, "asset_storage_backend", "local") or "local") == "minio" else "",
        "minio_prefix": str(getattr(args, "minio_prefix", "")) if str(getattr(args, "asset_storage_backend", "local") or "local") == "minio" else "",
    }
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report


def main() -> None:
    configure_logging(service="cube-logical-partition")
    report = run_logical_partition(parse_args())
    print("=== Ray logical partition job completed ===")
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
