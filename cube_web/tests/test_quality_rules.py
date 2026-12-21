import json
import threading
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4
from zoneinfo import ZoneInfo

from cube_web.services import quality_rules
from cube_web.services.quality_contracts import QualityResult
from cube_web.services.quality_object_reader import AssetInspection, QualityObjectReader
from cube_web.services.quality_rules import (
    RuleContext,
    default_enabled_optional_rules,
    default_rule_registry,
    evaluate_asset_readability_rows,
    evaluate_carbon_index_rules,
    reduce_quality_status,
    snapshot_rules,
)


def _result(status: str) -> QualityResult:
    now = datetime.now(UTC)
    return QualityResult(
        quality_run_id=uuid4(),
        rule_code="rule",
        status=status,
        finding_count=0,
        error_count=0,
        warning_count=0,
        metrics={},
        execution_error=None,
        started_at=now,
        completed_at=now,
    )


def test_status_reduction_is_normative() -> None:
    assert reduce_quality_status([], None) == "pass"
    assert reduce_quality_status([_result("warn")], None) == "warn"
    assert reduce_quality_status([_result("warn"), _result("fail")], None) == "fail"
    assert reduce_quality_status([_result("fail")], "object unavailable") == "error"


def test_time_bucket_consistency_uses_utc_date() -> None:
    rule = default_rule_registry().get("time_bucket_consistency")
    context = RuleContext(
        "carbon-a", "output-a", "carbon", None,
        _RowsRepository(
            ("output_id", "acquisition_time", "time_bucket"),
            [("index-a", datetime(2021, 1, 1, 6, 56, tzinfo=ZoneInfo("Asia/Shanghai")), "20201231-000142429")],
        ),
        None,
    )
    assert list(rule.evaluate(context)) == []


def test_snapshot_contains_every_interpretive_field() -> None:
    registry = default_rule_registry()
    optical = snapshot_rules(registry, data_type="optical", product_type="surface-reflectance")
    radar = snapshot_rules(registry, data_type="radar", product_type="sar")
    product = snapshot_rules(registry, data_type="product", product_type="annual")
    carbon = snapshot_rules(registry, data_type="carbon", product_type="xco2")
    sif = snapshot_rules(registry, data_type="carbon", product_type="sif")
    assert {
        "index_schema",
        "asset_readability",
        "asset_crs",
        "window_bounds",
        "cell_bbox_validity",
        "time_bucket_consistency",
        "grid_method_agreement",
    } <= {item.code for item in optical}
    assert {"index_schema", "asset_readability", "asset_crs", "window_bounds", "grid_method_agreement"} <= {item.code for item in radar}
    assert "product_year_consistency" not in {item.code for item in product}
    assert "optical_band_contract" in {item.code for item in optical}
    assert "product_band_contract" not in {item.code for item in product}
    assert not {"pixel_sample", "metadata_completeness", "declared_metadata_defects", "declared_metadata_warnings"} & {item.code for item in (*optical, *radar, *product, *carbon)}
    assert "asset_crs" not in {item.code for item in carbon}
    assert {
        "carbon_schema",
        "carbon_coordinates",
        "carbon_xco2_range",
    } <= {item.code for item in carbon}
    assert "carbon_sif_range" in {item.code for item in sif}
    assert "carbon_xco2_range" not in {item.code for item in sif}
    assert not {"carbon_observation_duplicates", "carbon_footprints"} & {item.code for item in carbon}
    assert all(item.name and item.applicability and item.implementation_version for item in (*optical, *radar, *product, *carbon))


def test_data_type_specific_rules_are_optional_and_can_be_disabled() -> None:
    registry = default_rule_registry()
    optional_codes = {
        "asset_crs",
        "optical_band_contract",
        "carbon_schema",
        "carbon_coordinates",
        "carbon_xco2_range",
        "carbon_sif_range",
    }

    assert optional_codes <= set(default_enabled_optional_rules())
    assert all(registry.get(code) is not None and not registry.get(code).mandatory for code in optional_codes)
    optical_without_optional = snapshot_rules(
        registry,
        data_type="optical",
        product_type="surface-reflectance",
        enabled_optional_rules=(),
    )
    assert not optional_codes & {item.code for item in optical_without_optional}
    assert {"index_schema", "asset_readability"} <= {item.code for item in optical_without_optional}


class _AssetCursor:
    description = tuple(SimpleNamespace(name=name) for name in ("source_asset_id", "cog_uri", "source_uri", "source_format", "checksum"))

    def __init__(self, row: tuple[object, ...]) -> None:
        self.row = row

    def __enter__(self) -> "_AssetCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, _sql: str, _params: tuple[object, ...]) -> None:
        return None

    def fetchall(self) -> list[tuple[object, ...]]:
        return [self.row]


class _AssetRepository:
    def __init__(self, row: tuple[object, ...]) -> None:
        self.row = row

    def cursor(self) -> _AssetCursor:
        return _AssetCursor(self.row)


class _RowsCursor:
    def __init__(self, columns: tuple[str, ...], rows: list[tuple[object, ...]]) -> None:
        self.description = tuple(SimpleNamespace(name=name) for name in columns)
        self.rows = rows

    def __enter__(self) -> "_RowsCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, _sql: str, _params: tuple[object, ...]) -> None:
        return None

    def fetchall(self) -> list[tuple[object, ...]]:
        return self.rows


class _RowsRepository:
    def __init__(self, columns: tuple[str, ...], rows: list[tuple[object, ...]]) -> None:
        self.columns = columns
        self.rows = rows

    def cursor(self) -> _RowsCursor:
        return _RowsCursor(self.columns, self.rows)


class _ObjectReader:
    def __init__(self, inspection: AssetInspection | None = None, error: Exception | None = None) -> None:
        self.inspection = inspection or AssetInspection()
        self.error = error
        self.calls: list[tuple[str, str, bool, int, str | None]] = []

    def inspect(
        self,
        uri: str,
        source_format: str,
        *,
        sample_pixels: bool = False,
        sample_band_index: int = 1,
        expected_checksum: str | None = None,
    ) -> AssetInspection:
        self.calls.append((uri, source_format, sample_pixels, sample_band_index, expected_checksum))
        if self.error is not None:
            raise self.error
        return self.inspection


def test_asset_readability_accepts_raw_carbon_and_resolves_cog_source_uri() -> None:
    rule = default_rule_registry().get("asset_readability")
    assert rule is not None
    checksum = "a" * 64
    raw_context = RuleContext(
        dataset_id="carbon-a", output_version="v1", data_type="carbon", product_type="xco2",
        repository=_AssetRepository(("raw-a", None, "s3://cube/cube/source/carbon/oco2.nc4", "netcdf", checksum)),
        object_reader=_ObjectReader(),
    )
    assert list(rule.evaluate(raw_context)) == []
    sif_reader = _ObjectReader()
    sif_context = RuleContext(
        dataset_id="carbon-sif", output_version="v1", data_type="carbon", product_type="xco2",
        repository=_AssetRepository(("sif-a", None, "s3://cube/cube/source/carbon/sample.sif", "sif", checksum)),
        object_reader=sif_reader,
    )
    assert list(rule.evaluate(sif_context)) == []
    assert sif_reader.calls == [("s3://cube/cube/source/carbon/sample.sif", "sif", False, 1, checksum)]
    optical_context = RuleContext(
        dataset_id="optical-a", output_version="v1", data_type="optical", product_type=None,
        repository=_AssetRepository(("cog-a", None, "s3://cube/cube/source/optical/a.tif", "cog", checksum)), object_reader=None,
    )
    assert [finding.error_code for finding in rule.evaluate(optical_context)] == ["object_reader_unavailable"]


def test_asset_readability_reports_real_open_failure_without_exposing_details() -> None:
    rule = default_rule_registry().get("asset_readability")
    assert rule is not None
    reader = _ObjectReader(error=OSError("secret-bearing storage failure"))
    context = RuleContext(
        dataset_id="optical-a",
        output_version="v1",
        data_type="optical",
        product_type=None,
        repository=_AssetRepository(
            (
                "cog-a",
                "s3://cube/cube/source/optical/a.tif",
                "s3://cube/cube/source/optical/a.tif",
                "cog",
                "a" * 64,
            )
        ),
        object_reader=reader,
    )

    findings = list(rule.evaluate(context))

    assert [finding.error_code for finding in findings] == ["source_object_unreadable"]
    assert findings[0].context == {"reason": "OSError"}
    assert "secret" not in findings[0].message


def test_asset_rules_are_scoped_to_the_current_output_version() -> None:
    executions = []

    class Cursor(_AssetCursor):
        def execute(self, sql, params):
            executions.append((sql, params))

    class Repository:
        def cursor(self):
            return Cursor(("asset-a", "s3://cube/a.tif", "s3://cube/a.tif", "cog", "a" * 64))

    rule = default_rule_registry().get("asset_readability")
    assert rule is not None
    context = RuleContext(
        dataset_id="optical-a",
        output_version="output-current",
        data_type="optical",
        product_type=None,
        repository=Repository(),
        object_reader=_ObjectReader(),
    )

    assert list(rule.evaluate(context)) == []
    assert executions[0][1] == ("optical-a", "output-current")
    assert "partition_indexes" in executions[0][0]
    assert "i.output_version = %s" in executions[0][0]


_ASSET_COLUMNS = ("source_asset_id", "cog_uri", "source_uri", "source_format", "checksum")


def _asset_rows(count: int) -> list[tuple[object, ...]]:
    return [
        (
            f"asset-{index}",
            f"s3://cube/cube/source/optical/{index}.tif",
            f"s3://cube/cube/source/optical/{index}.tif",
            "cog",
            "a" * 64,
        )
        for index in range(count)
    ]


def _asset_context(
    rows: list[tuple[object, ...]], *, object_reader: object, data_type: str = "optical",
) -> RuleContext:
    return RuleContext(
        dataset_id="optical-a",
        output_version="v1",
        data_type=data_type,
        product_type=None,
        repository=_RowsRepository(_ASSET_COLUMNS, rows),
        object_reader=object_reader,
    )


def test_asset_readability_concurrently_preserves_findings_and_order(monkeypatch) -> None:
    checksum = "a" * 64
    rows = [
        ("asset-a", "s3://cube/a.tif", "s3://cube/a.tif", "cog", checksum),
        ("asset-b", "s3://cube/b.tif", "s3://cube/b.tif", "cog", "invalid"),
        ("asset-c", "s3://cube/c.tif", "s3://cube/c.tif", "cog", checksum),
        ("asset-d", "https://cube/d.tif", "https://cube/d.tif", "cog", checksum),
        ("asset-e", "s3://cube/e.tif", "s3://cube/e.tif", "cog", checksum),
    ]
    lock = threading.Lock()
    both_started = threading.Event()
    started = 0
    calls: list[tuple[str, str, str | None]] = []

    def fake_inspect(
        self, uri, source_format, *, sample_pixels=False, sample_band_index=1, expected_checksum=None,
    ):
        nonlocal started
        with lock:
            calls.append((uri, source_format, expected_checksum))
            if uri in {"s3://cube/a.tif", "s3://cube/c.tif"}:
                started += 1
                if started == 2:
                    both_started.set()
        if uri in {"s3://cube/a.tif", "s3://cube/c.tif"}:
            assert both_started.wait(timeout=5)
        if uri == "s3://cube/c.tif":
            raise OSError("secret-bearing storage failure")
        return AssetInspection()

    monkeypatch.setattr(QualityObjectReader, "inspect", fake_inspect)
    rule = default_rule_registry().get("asset_readability")
    assert rule is not None
    reader = QualityObjectReader()

    findings = list(rule.evaluate(_asset_context(rows, object_reader=reader)))

    assert [(finding.source_asset_id, finding.error_code) for finding in findings] == [
        ("asset-b", "invalid_checksum"),
        ("asset-c", "source_object_unreadable"),
        ("asset-d", "invalid_cog_uri"),
    ]
    assert findings[1].context == {"reason": "OSError"}
    assert "secret" not in findings[1].message
    assert sorted(calls) == sorted([
        ("s3://cube/a.tif", "cog", checksum),
        ("s3://cube/c.tif", "cog", checksum),
        ("s3://cube/e.tif", "cog", checksum),
    ])
    row_dicts = [dict(zip(_ASSET_COLUMNS, row)) for row in rows]
    assert findings == list(evaluate_asset_readability_rows(row_dicts, data_type="optical", object_reader=reader))


def test_asset_readability_concurrency_opts_out_for_custom_readers_and_carbon(monkeypatch) -> None:
    checksum = "a" * 64
    main_thread = threading.get_ident()
    calls: list[tuple[int, str]] = []

    def fake_inspect(
        self, uri, source_format, *, sample_pixels=False, sample_band_index=1, expected_checksum=None,
    ):
        calls.append((threading.get_ident(), uri))
        return AssetInspection()

    monkeypatch.setattr(QualityObjectReader, "inspect", fake_inspect)
    rule = default_rule_registry().get("asset_readability")
    assert rule is not None

    class CustomReader(QualityObjectReader):
        pass

    assert list(rule.evaluate(_asset_context(_asset_rows(3), object_reader=CustomReader()))) == []
    assert len(calls) == 3
    assert {thread for thread, _ in calls} == {main_thread}

    calls.clear()
    carbon_rows = [
        (f"carbon-{index}", None, f"s3://cube/carbon/{index}.nc4", "netcdf", checksum)
        for index in range(3)
    ]
    carbon_reader = QualityObjectReader()
    assert list(rule.evaluate(_asset_context(carbon_rows, object_reader=carbon_reader, data_type="carbon"))) == []
    assert len(calls) == 3
    assert {thread for thread, _ in calls} == {main_thread}

    calls.clear()
    single_reader = QualityObjectReader()
    assert list(rule.evaluate(_asset_context(_asset_rows(1), object_reader=single_reader))) == []
    assert len(calls) == 1
    assert {thread for thread, _ in calls} == {main_thread}

    calls.clear()
    direct_rows = [dict(zip(_ASSET_COLUMNS, row)) for row in _asset_rows(2)]
    assert list(evaluate_asset_readability_rows(direct_rows, data_type="optical", object_reader=QualityObjectReader())) == []
    assert len(calls) == 2
    assert {thread for thread, _ in calls} == {main_thread}


def test_asset_readability_bounds_workers_per_run_and_releases_pool(monkeypatch) -> None:
    expected_workers = min(
        quality_rules._ASSET_INSPECT_PER_RUN_WORKERS,
        quality_rules._ASSET_INSPECT_GLOBAL_LIMIT,
    )
    rows = _asset_rows(expected_workers * 3)
    lock = threading.Lock()
    ready = threading.Event()
    release = threading.Event()
    active = 0
    max_active = 0
    started = 0

    def fake_inspect(
        self, uri, source_format, *, sample_pixels=False, sample_band_index=1, expected_checksum=None,
    ):
        nonlocal active, max_active, started
        with lock:
            active += 1
            started += 1
            max_active = max(max_active, active)
            if started >= expected_workers:
                ready.set()
        try:
            assert release.wait(timeout=5)
        finally:
            with lock:
                active -= 1
        return AssetInspection()

    monkeypatch.setattr(QualityObjectReader, "inspect", fake_inspect)
    rule = default_rule_registry().get("asset_readability")
    assert rule is not None
    releaser = threading.Thread(target=lambda: (ready.wait(timeout=5), release.set()), daemon=True)
    releaser.start()

    findings = list(rule.evaluate(_asset_context(rows, object_reader=QualityObjectReader())))
    releaser.join(timeout=5)

    assert findings == []
    assert started == len(rows)
    assert max_active == expected_workers
    assert not [thread for thread in threading.enumerate() if thread.name.startswith("cube-web-quality-inspect")]


def test_asset_readability_enforces_global_limit_across_simultaneous_runs(monkeypatch) -> None:
    limit = 2
    monkeypatch.setattr(quality_rules, "_ASSET_INSPECT_SLOTS", threading.BoundedSemaphore(limit))
    rows = _asset_rows(4)
    lock = threading.Lock()
    ready = threading.Event()
    release = threading.Event()
    active = 0
    max_active = 0
    started = 0

    def fake_inspect(
        self, uri, source_format, *, sample_pixels=False, sample_band_index=1, expected_checksum=None,
    ):
        nonlocal active, max_active, started
        with lock:
            active += 1
            started += 1
            max_active = max(max_active, active)
            if started >= limit:
                ready.set()
        try:
            assert release.wait(timeout=5)
        finally:
            with lock:
                active -= 1
        return AssetInspection()

    monkeypatch.setattr(QualityObjectReader, "inspect", fake_inspect)
    rule = default_rule_registry().get("asset_readability")
    assert rule is not None
    results: list[list[object]] = []
    errors: list[BaseException] = []

    def consume() -> None:
        try:
            results.append(list(rule.evaluate(_asset_context(rows, object_reader=QualityObjectReader()))))
        except BaseException as exc:
            errors.append(exc)

    consumers = [threading.Thread(target=consume) for _ in range(2)]
    for consumer in consumers:
        consumer.start()
    releaser = threading.Thread(target=lambda: (ready.wait(timeout=5), release.set()), daemon=True)
    releaser.start()
    for consumer in consumers:
        consumer.join(timeout=10)
    releaser.join(timeout=5)

    assert not errors
    assert results == [[], []]
    assert started == len(rows) * 2
    assert max_active == limit
    assert not [thread for thread in threading.enumerate() if thread.name.startswith("cube-web-quality-inspect")]


def test_asset_readability_submits_a_limited_rolling_window(monkeypatch) -> None:
    monkeypatch.setattr(quality_rules, "_ASSET_INSPECT_WINDOW", 3)
    pulled: list[int] = []

    def rows():
        for index in range(10):
            pulled.append(index)
            values = (f"asset-{index}", f"https://cube/{index}.tif", f"https://cube/{index}.tif", "cog", "a" * 64)
            yield dict(zip(_ASSET_COLUMNS, values))

    findings = quality_rules._evaluate_asset_readability_rows_concurrently(
        rows(), data_type="optical", object_reader=QualityObjectReader(),
    )
    first = next(findings)
    assert first.error_code == "invalid_cog_uri"
    assert pulled == [0, 1, 2]
    rest = list(findings)
    assert len(rest) == 9
    assert pulled == list(range(10))


def test_asset_readability_closes_pool_when_generator_is_closed_early(monkeypatch) -> None:
    monkeypatch.setattr(QualityObjectReader, "inspect", lambda self, *args, **kwargs: AssetInspection())
    rows = [
        ("asset-invalid", "https://cube/invalid.tif", "https://cube/invalid.tif", "cog", "a" * 64),
        *_asset_rows(8),
    ]
    rule = default_rule_registry().get("asset_readability")
    assert rule is not None
    findings = rule.evaluate(_asset_context(rows, object_reader=QualityObjectReader()))
    first = next(findings)
    assert first.error_code == "invalid_cog_uri"
    findings.close()
    assert not [thread for thread in threading.enumerate() if thread.name.startswith("cube-web-quality-inspect")]


def test_asset_crs_rejects_non_parseable_coordinate_system() -> None:
    rule = default_rule_registry().get("asset_crs")
    assert rule is not None
    context = RuleContext(
        dataset_id="optical-a",
        output_version="v1",
        data_type="optical",
        product_type=None,
        repository=_RowsRepository(
            ("source_asset_id", "cog_uri", "source_format", "crs", "checksum"),
            [("asset-a", "s3://cube/a.tif", "cog", "EPSG:not-a-code", "a" * 64)],
        ),
        object_reader=None,
    )

    assert [finding.error_code for finding in rule.evaluate(context)] == ["invalid_crs"]


def test_asset_crs_compares_declared_value_with_raster_metadata() -> None:
    rule = default_rule_registry().get("asset_crs")
    assert rule is not None
    context = RuleContext(
        dataset_id="optical-a",
        output_version="v1",
        data_type="optical",
        product_type=None,
        repository=_RowsRepository(
            ("source_asset_id", "cog_uri", "source_format", "crs", "checksum"),
            [("asset-a", "s3://cube/a.tif", "cog", "EPSG:3857", "a" * 64)],
        ),
        object_reader=_ObjectReader(AssetInspection(crs="EPSG:4326")),
    )

    assert [finding.error_code for finding in rule.evaluate(context)] == ["crs_metadata_mismatch"]


def test_radar_datasets_no_longer_carry_a_band_contract_rule() -> None:
    """Radar band typing is not enforced: SAR-derived products use variable bands."""

    assert default_rule_registry().get("radar_band_contract") is None
    assert "radar_band_contract" not in default_enabled_optional_rules()


def test_optical_band_contract_accepts_known_quality_variables_only() -> None:
    rule = default_rule_registry().get("optical_band_contract")
    assert rule is not None
    context = RuleContext(
        dataset_id="optical-a",
        output_version="v1",
        data_type="optical",
        product_type="surface-reflectance",
        repository=_RowsRepository(
            ("source_asset_id", "band_code", "band_type"),
            [
                ("asset-red", "sr_band3", "spectral"),
                ("asset-qa", "radsat_qa", "variable"),
                ("asset-invalid", "temperature", "variable"),
            ],
        ),
        object_reader=None,
    )

    findings = list(rule.evaluate(context))

    assert [(finding.source_asset_id, finding.error_code) for finding in findings] == [
        ("asset-invalid", "invalid_band_type"),
    ]


def test_optical_band_contract_semantics_are_recorded_in_rule_snapshots() -> None:
    snapshots = {
        item.code: item
        for item in snapshot_rules(
            default_rule_registry(),
            data_type="optical",
            product_type="surface-reflectance",
        )
    }

    assert snapshots["optical_band_contract"].implementation_version == "1.1.0"
    assert "radsat_qa" in snapshots["optical_band_contract"].parameters["allowed_variable_bands"]


def test_carbon_sif_snapshot_records_measurement_value_validation() -> None:
    snapshots = {
        item.code: item
        for item in snapshot_rules(
            default_rule_registry(),
            data_type="carbon",
            product_type="sif",
        )
    }

    assert snapshots["carbon_sif_range"].implementation_version == "1.1.0"
    assert snapshots["carbon_sif_range"].parameters["value_sources"] == [
        "metadata_json.measurement_values",
        "xco2",
    ]


def test_carbon_rules_validate_current_partition_index_observations() -> None:
    registry = default_rule_registry()
    attributes = {
        "observation_id": "obs-1",
        "center_lon": 116.3,
        "center_lat": 39.9,
        "xco2": 417.2,
        "quality_flag": "0",
        "footprint_geojson": {"type": "Polygon", "coordinates": []},
    }
    context = RuleContext(
        dataset_id="carbon-a",
        output_version="v1",
        data_type="carbon",
        product_type="xco2",
        repository=_RowsRepository(
            ("output_id", "source_asset_id", "attributes"),
            [("index-1", "asset-1", attributes)],
        ),
        object_reader=None,
    )

    for code in (
        "carbon_schema",
        "carbon_coordinates",
        "carbon_xco2_range",
    ):
        rule = registry.get(code)
        assert rule is not None
        assert list(rule.evaluate(context)) == []


def test_carbon_rules_report_invalid_index_observation_with_index_id() -> None:
    registry = default_rule_registry()
    context = RuleContext(
        dataset_id="carbon-a",
        output_version="v1",
        data_type="carbon",
        product_type="xco2",
        repository=_RowsRepository(
            ("output_id", "source_asset_id", "attributes"),
            [
                ("index-1", "asset-1", {"observation_id": "obs-1", "center_lon": 181, "center_lat": 0, "xco2": 1001, "quality_flag": ""}),
                ("index-2", "asset-1", {"observation_id": "obs-2", "center_lon": 116, "center_lat": 40, "xco2": 417, "quality_flag": "1"}),
            ],
        ),
        object_reader=None,
    )

    findings = []
    for code in (
        "carbon_schema",
        "carbon_coordinates",
        "carbon_xco2_range",
    ):
        rule = registry.get(code)
        assert rule is not None
        findings.extend(rule.evaluate(context))
    codes = [finding.error_code for finding in findings]
    assert "invalid_coordinates" in codes
    assert "xco2_out_of_range" in codes
    assert "missing_quality_flag" not in codes
    assert "duplicate_observation_id" not in codes
    assert "missing_footprint" not in codes
    assert all(finding.index_id for finding in findings)


def test_carbon_sif_range_uses_sif_bounds() -> None:
    rule = default_rule_registry().get("carbon_sif_range")
    assert rule is not None
    context = RuleContext(
        dataset_id="carbon-sif",
        output_version="v1",
        data_type="carbon",
        product_type="sif",
        repository=_RowsRepository(
            ("output_id", "source_asset_id", "attributes"),
            [
                ("index-good", "asset-1", {"observation_id": "obs-1", "center_lon": 116, "center_lat": 40, "xco2": 1.25}),
                ("index-bad", "asset-1", {"observation_id": "obs-2", "center_lon": 116, "center_lat": 40, "xco2": 5.1}),
            ],
        ),
        object_reader=None,
    )

    findings = list(rule.evaluate(context))
    assert [finding.error_code for finding in findings] == ["sif_out_of_range"]
    assert findings[0].index_id == "index-bad"


def test_carbon_sif_range_validates_metadata_measurements_and_legacy_primary() -> None:
    rule = default_rule_registry().get("carbon_sif_range")
    assert rule is not None
    context = RuleContext(
        dataset_id="carbon-sif",
        output_version="v1",
        data_type="carbon",
        product_type="sif",
        repository=_RowsRepository(
            ("output_id", "source_asset_id", "attributes"),
            [
                (
                    "index-secondary-bad",
                    "asset-1",
                    {
                        "observation_id": "obs-1",
                        "center_lon": 116,
                        "center_lat": 40,
                        "xco2": 1.25,
                        "metadata_json": json.dumps({
                            "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 5.5},
                        }),
                    },
                ),
                (
                    "index-primary-bad",
                    "asset-1",
                    {
                        "observation_id": "obs-2",
                        "center_lon": 116,
                        "center_lat": 40,
                        "xco2": 6.0,
                        "metadata_json": json.dumps({
                            "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": 0.25},
                        }),
                    },
                ),
                (
                    "index-null-secondary",
                    "asset-1",
                    {
                        "observation_id": "obs-3",
                        "center_lon": 116,
                        "center_lat": 40,
                        "xco2": 1.25,
                        "metadata_json": json.dumps({
                            "measurement_values": {"SIF_758nm": 1.25, "SIF_771nm": None},
                        }),
                    },
                ),
                (
                    "index-legacy",
                    "asset-1",
                    {"observation_id": "obs-4", "center_lon": 116, "center_lat": 40, "xco2": 0.5},
                ),
            ],
        ),
        object_reader=None,
    )

    findings = list(rule.evaluate(context))

    assert [(finding.index_id, finding.error_code, finding.context["measurement_name"]) for finding in findings] == [
        ("index-secondary-bad", "sif_out_of_range", "SIF_771nm"),
        ("index-primary-bad", "sif_out_of_range", "xco2"),
    ]


def test_carbon_rules_do_not_treat_missing_quality_flag_as_invalid() -> None:
    registry = default_rule_registry()
    context = RuleContext(
        dataset_id="carbon-a",
        output_version="v1",
        data_type="carbon",
        product_type="sif",
        repository=_RowsRepository(
            ("output_id", "source_asset_id", "attributes"),
            [
                ("index-missing-flag", "asset-1", {"observation_id": "obs-1", "center_lon": 116, "center_lat": 40, "xco2": 1.25}),
                (
                    "index-null-flag",
                    "asset-1",
                    {"observation_id": "obs-2", "center_lon": 116, "center_lat": 40, "xco2": 0.25, "quality_flag": None},
                ),
            ],
        ),
        object_reader=None,
    )

    for code in ("carbon_schema", "carbon_coordinates", "carbon_sif_range"):
        rule = registry.get(code)
        assert rule is not None
        assert list(rule.evaluate(context)) == []


class _StreamingCursor:
    description = tuple(SimpleNamespace(name=name) for name in ("output_id", "source_asset_id", "attributes"))

    def __init__(self, repository: "_StreamingRepository") -> None:
        self.repository = repository
        self.offset = 0
        self.closed = False

    def __enter__(self) -> "_StreamingCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        self.closed = True

    def execute(self, sql: str, params: tuple[object, ...]) -> None:
        self.repository.executions.append((sql, params))

    def fetchmany(self, size: int) -> list[dict[str, object]]:
        self.repository.fetch_sizes.append(size)
        batch = self.repository.rows[self.offset : self.offset + size]
        self.offset += len(batch)
        return batch


class _StreamingRepository:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self.rows = rows
        self.executions: list[tuple[str, tuple[object, ...]]] = []
        self.fetch_sizes: list[int] = []
        self.cursors: list[_StreamingCursor] = []

    def cursor(self, **_kwargs: object) -> _StreamingCursor:
        cursor = _StreamingCursor(self)
        self.cursors.append(cursor)
        return cursor


def _carbon_stream_context(rows: list[dict[str, object]], *, product_type: str = "xco2"):
    repository = _StreamingRepository(rows)
    context = RuleContext(
        dataset_id="carbon-a",
        output_version="v1",
        data_type="carbon",
        product_type=product_type,
        repository=repository,
        object_reader=None,
    )
    return context, repository


def test_carbon_rules_use_one_bounded_stream_for_independent_findings(monkeypatch) -> None:
    monkeypatch.setattr(quality_rules, "_CARBON_INDEX_FETCH_SIZE", 2)
    rows = [
        {
            "output_id": "index-1",
            "source_asset_id": "asset-1",
            "attributes": {"observation_id": "obs-1", "center_lon": 181, "center_lat": 0, "xco2": 1200},
        },
        {
            "output_id": "index-2",
            "source_asset_id": "asset-1",
            "attributes": {"observation_id": "obs-2", "center_lon": 116, "center_lat": 40, "xco2": 417},
        },
        {
            "output_id": "index-3",
            "source_asset_id": "asset-1",
            "attributes": {"observation_id": "obs-3", "center_lon": None, "center_lat": 40, "xco2": 418},
        },
    ]
    context, repository = _carbon_stream_context(rows)

    events = list(evaluate_carbon_index_rules(
        context, ("carbon_schema", "carbon_coordinates", "carbon_xco2_range"),
    ))

    assert len(repository.executions) == 1
    assert "FROM partition_indexes" in repository.executions[0][0]
    assert repository.fetch_sizes == [2, 2, 2]
    assert repository.cursors[0].closed is True
    assert {code for code, _finding in events} == {"carbon_coordinates", "carbon_xco2_range"}
    assert [(code, finding.index_id, finding.error_code) for code, finding in events] == [
        ("carbon_coordinates", "index-1", "invalid_coordinates"),
        ("carbon_xco2_range", "index-1", "xco2_out_of_range"),
        ("carbon_coordinates", "index-3", "invalid_coordinates"),
    ]


def test_carbon_sif_range_keeps_product_units_and_fill_distinct() -> None:
    rule = default_rule_registry().get("carbon_sif_range")
    assert rule is not None
    context = RuleContext(
        dataset_id="carbon-sif",
        output_version="v1",
        data_type="carbon",
        product_type="sif",
        repository=_RowsRepository(
            ("output_id", "source_asset_id", "attributes"),
            [
                (
                    "index-oco2",
                    "asset-1",
                    {
                        "satellite": "OCO-2",
                        "observation_id": "obs-1",
                        "center_lon": 116,
                        "center_lat": 40,
                        "xco2": 8.0,
                        "metadata_json": json.dumps({
                            "measurement_values": {"SIF_740nm": 8.0, "Daily_SIF_740nm": -6.0},
                            "measurement_units": {"SIF_740nm": "W/m^2/sr/\u00b5m"},
                        }),
                    },
                ),
                (
                    "index-tropomi",
                    "asset-1",
                    {
                        "satellite": "Sentinel-5P/TROPOMI",
                        "observation_id": "obs-2",
                        "center_lon": 116,
                        "center_lat": 40,
                        "xco2": -2.1,
                        "metadata_json": json.dumps({
                            "measurement_values": {
                                "SIF_743": 9.96921e36,
                                "SIF_735": -2.1,
                            },
                            "measurement_units": {
                                "SIF_743": "mW/m2/sr/nm",
                                "SIF_735": "mW/m2/sr/nm",
                            },
                        }),
                    },
                ),
                (
                    "index-tropomi-bad",
                    "asset-1",
                    {
                        "satellite": "TROPOMI",
                        "observation_id": "obs-3",
                        "center_lon": 116,
                        "center_lat": 40,
                        "xco2": 12.0,
                        "metadata_json": json.dumps({
                            "measurement_values": {
                                "SIF_743": 12.0,
                                "SIF_735": 1.0,
                            },
                        }),
                    },
                ),
            ],
        ),
        object_reader=None,
    )

    findings = list(rule.evaluate(context))

    assert [(finding.index_id, finding.context["measurement_name"]) for finding in findings] == [
        ("index-tropomi-bad", "SIF_743"),
    ]
    assert findings[0].context["expected_range"] == [-10.0, 10.0]


def test_carbon_group_respects_rule_selectability_and_cancellation() -> None:
    rows = [
        {
            "output_id": "index-1",
            "source_asset_id": "asset-1",
            "attributes": {"observation_id": "obs-1", "center_lon": 181, "center_lat": 0, "xco2": 6.0},
        },
    ]
    context, repository = _carbon_stream_context(rows, product_type="sif")

    selected = list(evaluate_carbon_index_rules(context, ("carbon_sif_range",)))
    assert [code for code, _finding in selected] == ["carbon_sif_range"]
    assert len(repository.executions) == 1
    assert repository.cursors[0].closed is True

    context, repository = _carbon_stream_context(rows, product_type="sif")
    events = evaluate_carbon_index_rules(context, ("carbon_schema", "carbon_coordinates", "carbon_sif_range"))
    first = next(events)
    assert first[0] == "carbon_coordinates"
    assert repository.cursors[0].closed is False
    events.close()
    assert repository.cursors[0].closed is True


def test_time_bucket_consistency_reports_missing_and_mismatch_rows() -> None:
    rule = default_rule_registry().get("time_bucket_consistency")
    assert rule is not None
    context = RuleContext(
        "carbon-a", "output-a", "carbon", None,
        _RowsRepository(
            ("output_id", "acquisition_time", "time_bucket"),
            [
                ("index-missing", datetime(2021, 1, 1, tzinfo=UTC), ""),
                ("index-mismatch", datetime(2021, 1, 2, tzinfo=UTC), "20210101-000000000"),
                ("index-no-time", None, "20210101-000000000"),
            ],
        ),
        None,
    )

    assert [(finding.index_id, finding.error_code) for finding in rule.evaluate(context)] == [
        ("index-missing", "missing_time_bucket"),
        ("index-mismatch", "time_bucket_mismatch"),
    ]


def test_carbon_rules_keep_alias_precedence_and_missing_field_order() -> None:
    registry = default_rule_registry()
    coordinates = registry.get("carbon_coordinates")
    schema = registry.get("carbon_schema")
    assert coordinates is not None and schema is not None
    explicit = RuleContext(
        "carbon-a", "v1", "carbon", None,
        _RowsRepository(
            ("output_id", "source_asset_id", "attributes"),
            [(
                "index-explicit",
                "asset-1",
                {"observation_id": "obs-1", "lon": 181, "center_lon": 116, "lat": 40, "center_lat": 40, "xco2": 417},
            )],
        ),
        None,
    )
    assert [finding.error_code for finding in coordinates.evaluate(explicit)] == ["invalid_coordinates"]

    missing = RuleContext(
        "carbon-a", "v1", "carbon", None,
        _RowsRepository(
            ("output_id", "source_asset_id", "attributes"),
            [("index-missing", "asset-1", {"xco2": 417})],
        ),
        None,
    )
    findings = list(schema.evaluate(missing))
    assert [finding.message for finding in findings] == ["missing carbon fields: lat, lon, observation_id"]


def test_carbon_rules_report_missing_indexes_for_empty_output() -> None:
    context, _repository = _carbon_stream_context([])

    events = list(evaluate_carbon_index_rules(context, ("carbon_schema", "carbon_coordinates")))

    assert [(code, finding.error_code) for code, finding in events] == [
        ("carbon_schema", "missing_carbon_indexes"),
    ]


def test_carbon_rules_do_not_report_missing_indexes_for_other_selected_rules_only() -> None:
    context, _repository = _carbon_stream_context([])

    assert list(evaluate_carbon_index_rules(context, ("carbon_coordinates",))) == []
