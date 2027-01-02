from __future__ import annotations

from cube_web.services.error_messages import sanitize_error_message


def test_database_unique_violation_becomes_readable_without_internals() -> None:
    raw = (
        'duplicate key value violates unique constraint "rs_cube_cell_fact_grid_type_grid_level_space_code_time_buck_key" '
        "DETAIL: Key (grid_type, grid_level, space_code, time_bucket, band, cube_version)="
        "(mgrs, 0, 49SFU, 202106, band1, v1) already exists."
    )

    message = sanitize_error_message(RuntimeError(raw))

    assert message
    assert "唯一键冲突" in message
    for leaked in ("duplicate key", "DETAIL:", "rs_cube_cell_fact", "49SFU", "constraint"):
        assert leaked not in message


def test_database_exception_cause_is_classified() -> None:
    class UniqueViolation(Exception):
        pass

    error = RuntimeError("ingest execution failed")
    error.__cause__ = UniqueViolation("value violates unique constraint")

    message = sanitize_error_message(error)

    assert message == "入库失败：相同的数据记录已存在（唯一键冲突），请确认数据是否已入库，避免重复写入。"


def test_non_database_message_keeps_context_and_redacts_secrets_and_uris() -> None:
    raw = (
        "upload failed for s3://cube/private/scene.tif using postgresql://u@db/cube "
        "with pwd=bravo token=charlie"
    )

    message = sanitize_error_message(RuntimeError(raw))

    assert message
    assert "upload failed" in message
    assert "s3://cube" not in message
    assert "postgresql://u" not in message
    assert "bravo" not in message
    assert "charlie" not in message
    assert sanitize_error_message("index write failed") == "index write failed"
