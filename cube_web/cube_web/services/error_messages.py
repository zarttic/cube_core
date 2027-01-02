from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

MAX_ERROR_MESSAGE_LENGTH = 1000
_FALLBACK_ERROR_MESSAGE = "入库执行失败"

_CREDENTIAL_PATTERN = re.compile(
    r"(?i)\b(?:passwd|pwd|secret(?:_key)?|token|access[_-]?key)\s*[:=]\s*[^\s,;]+"
)
_OBJECT_URI_PATTERN = re.compile(r"(?i)\bs3://[^\s\"'<>]+")
_CONNECTION_URI_PATTERN = re.compile(r"(?i)\b(?:postgres(?:ql)?|mysql|mariadb|redis)://[^\s\"'<>]+")
_BEARER_PATTERN = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+")

_UNIQUE_PATTERN = re.compile(
    r"duplicate key value violates unique constraint|duplicate key|unique violation|unique constraint",
    re.IGNORECASE,
)
_FOREIGN_KEY_PATTERN = re.compile(r"foreign key constraint|violates foreign key", re.IGNORECASE)
_NOT_NULL_PATTERN = re.compile(r"not-null constraint|null value in column", re.IGNORECASE)
_CHECK_PATTERN = re.compile(r"check constraint|violates check", re.IGNORECASE)
_CONNECTION_PATTERN = re.compile(
    r"server closed the connection|connection (?:refused|reset|failed|timed out)|could not connect|"
    r"timeout expired|connection timeout|no route to host|network is unreachable|terminating connection due to",
    re.IGNORECASE,
)
_RAW_DATABASE_PATTERN = re.compile(
    r"(?:\b(?:DETAIL|HINT|SQLSTATE|ERROR):|psycopg\d?|syntax error at or near|"
    r"\bconstraint\s+\"|relation\s+\"[^\"]+\"\s+does not exist|column\s+\"[^\"]+\"\s+does not exist|"
    r"permission denied for|current transaction is aborted|transaction is aborted)",
    re.IGNORECASE,
)

_UNIQUE_EXCEPTION_NAMES = frozenset({"UniqueViolation"})
_FOREIGN_KEY_EXCEPTION_NAMES = frozenset({"ForeignKeyViolation"})
_NOT_NULL_EXCEPTION_NAMES = frozenset({"NotNullViolation"})
_CHECK_EXCEPTION_NAMES = frozenset({"CheckViolation"})
_CONNECTION_EXCEPTION_NAMES = frozenset(
    {"OperationalError", "InterfaceError", "PoolTimeout", "PoolClosed", "ConnectionTimeout", "TooManyConnections"}
)
_INTEGRITY_EXCEPTION_NAMES = frozenset({"IntegrityError"})
_DATABASE_EXCEPTION_NAMES = frozenset({"DatabaseError", "ProgrammingError", "DataError", "InternalError"})


def _exception_details(value: BaseException) -> tuple[set[str], str]:
    names: set[str] = set()
    messages: list[str] = []
    current: BaseException | None = value
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        names.add(type(current).__name__)
        text = str(current).strip()
        if text:
            messages.append(text)
        current = current.__cause__ or current.__context__
    return names, " | ".join(messages)


def _database_error_message(names: set[str], raw: str) -> str | None:
    lowered = raw.lower()
    if names & _UNIQUE_EXCEPTION_NAMES or _UNIQUE_PATTERN.search(raw):
        if any(table in lowered for table in (
            "rs_cube_cell_fact",
            "rs_carbon_observation_fact",
            "rs_product_cell_fact",
            "rs_entity_tile_asset",
            "rs_raw_scene_asset",
        )):
            return "入库失败：相同的格元或观测记录已存在（唯一键冲突），请确认数据是否已入库，避免重复写入。"
        return "入库失败：相同的数据记录已存在（唯一键冲突），请确认数据是否已入库，避免重复写入。"
    if names & _FOREIGN_KEY_EXCEPTION_NAMES or _FOREIGN_KEY_PATTERN.search(raw):
        return "入库失败：关联的数据不存在或已被删除，请刷新后重试。"
    if names & _NOT_NULL_EXCEPTION_NAMES or _NOT_NULL_PATTERN.search(raw):
        return "入库失败：必填数据缺失，请检查输出数据后重试。"
    if names & _CHECK_EXCEPTION_NAMES or _CHECK_PATTERN.search(raw):
        return "入库失败：数据不符合目标表的校验规则，请检查输出数据后重试。"
    if names & _INTEGRITY_EXCEPTION_NAMES:
        return "入库失败：数据不符合目标表的完整性约束，请检查输出数据后重试。"
    if names & _CONNECTION_EXCEPTION_NAMES or _CONNECTION_PATTERN.search(raw):
        return "入库失败：数据库连接异常，请稍后重试；如持续失败请联系管理员。"
    if names & _DATABASE_EXCEPTION_NAMES or _RAW_DATABASE_PATTERN.search(raw):
        return "入库失败：数据库写入异常，请稍后重试；如持续失败请联系管理员。"
    return None


def _redact_sensitive(message: str) -> str:
    message = _CREDENTIAL_PATTERN.sub("[credential redacted]", message)
    message = _OBJECT_URI_PATTERN.sub("[object URI redacted]", message)
    message = _CONNECTION_URI_PATTERN.sub("[connection URI redacted]", message)
    return _BEARER_PATTERN.sub("[credential redacted]", message)


def sanitize_error_message(
    value: str | BaseException | None,
    *,
    default: str | None = _FALLBACK_ERROR_MESSAGE,
    max_length: int = MAX_ERROR_MESSAGE_LENGTH,
) -> str | None:
    """Return an operator-readable error without raw database details or secrets.

    Existing persisted rows may contain PostgreSQL/OpenGauss diagnostics from older
    workers, so this is applied both when writing failures and when reading them
    through API responses.  Plain application messages (for example
    ``index write failed``) are preserved.
    """
    if value is None:
        return default
    if isinstance(value, BaseException):
        names, raw = _exception_details(value)
    else:
        names, raw = set(), str(value).strip()
    raw = raw.strip()
    if not raw:
        return default
    database_message = _database_error_message(names, raw)
    if database_message is not None:
        return database_message[:max_length]
    message = " ".join(raw.split())
    message = _redact_sensitive(message)
    if not message:
        return default
    return message[:max_length]


def sanitize_ingest_record_errors(record: Mapping[str, Any]) -> dict[str, Any]:
    """Sanitize legacy error fields in one dataset ingest-record response row."""
    cleaned = dict(record)
    if "error_message" in cleaned:
        cleaned["error_message"] = sanitize_error_message(cleaned.get("error_message"), default=None)

    def sanitize_history(value: Any) -> Any:
        if not isinstance(value, (list, tuple)):
            return value
        history: list[Any] = []
        for item in value:
            if isinstance(item, Mapping):
                entry = dict(item)
                if "error_message" in entry:
                    entry["error_message"] = sanitize_error_message(entry.get("error_message"), default=None)
                history.append(entry)
            else:
                history.append(item)
        return history

    if "retry_history" in cleaned:
        cleaned["retry_history"] = sanitize_history(cleaned.get("retry_history"))
    provenance = cleaned.get("provenance")
    if isinstance(provenance, Mapping):
        sanitized_provenance = dict(provenance)
        if "retry_history" in sanitized_provenance:
            sanitized_provenance["retry_history"] = sanitize_history(sanitized_provenance.get("retry_history"))
        cleaned["provenance"] = sanitized_provenance
    return cleaned
