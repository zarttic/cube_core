from cube_web.services.config_store import normalized_config, normalized_stored_config
from cube_web.services.quality_rules import default_enabled_optional_rules


def test_legacy_quality_config_defaults_to_every_optional_rule() -> None:
    config = normalized_stored_config({"quality": {"optical": {"target_crs": "EPSG:4326", "history_limit": 20}}})

    assert set(config["quality"]["enabled_optional_rules"]) == set(default_enabled_optional_rules())


def test_stored_isea4h_level_outside_current_range_is_migrated() -> None:
    config = normalized_stored_config({
        "partition": {"optical": {"grid_type": "isea4h", "grid_level": 11}},
    })

    assert config["partition"]["optical"]["grid_level"] == 6


def test_partition_target_crs_is_not_stored_but_quality_target_crs_is() -> None:
    config = normalized_stored_config({
        "partition": {"optical": {"target_crs": "EPSG:32648"}},
        "quality": {"optical": {"target_crs": "EPSG:32648"}},
    })

    assert "target_crs" not in config["partition"]["optical"]
    assert config["quality"]["optical"]["target_crs"] == "EPSG:32648"


def test_normalized_update_keeps_quality_target_crs_and_ignores_partition_field() -> None:
    config = normalized_config({
        "partition": {"optical": {"grid_level": 4, "target_crs": "EPSG:32648"}},
        "quality": {"optical": {"target_crs": "EPSG:32648"}},
    })

    assert config["partition"]["optical"]["grid_level"] == 4
    assert "target_crs" not in config["partition"]["optical"]
    assert config["quality"]["optical"]["target_crs"] == "EPSG:32648"
