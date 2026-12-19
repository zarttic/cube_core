"""Server-attested eligibility and immutable, non-runnable microbatch proposals.

A proposal does not claim any queue row, create a Ray Job, or grant authority to
execute. Recovery and individual cancellation still use the singleton queue.
"""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from hashlib import sha256
from math import ceil, isfinite
from typing import TYPE_CHECKING, Any

from cube_web.services.access_control import is_admin_role
from cube_web.services.partition_contracts import StrictPartitionRequest, effective_dataset_request

if TYPE_CHECKING:
    from cube_web.services.partition_job_store import PostgresPartitionJobStore

_VERSION = re.compile(r"^[a-zA-Z0-9_.-]{1,128}$")
_OBJECT_COMPONENT = re.compile(r"[A-Za-z0-9_~.-]+")
_MAX_MEMBERS = 8
_MAX_CELLS = 20000
_MAX_ASSETS_COST = 160000


@lru_cache(maxsize=256)
def _source_crs_mode(crs_text: str) -> str | None:
    """Classify a declared source CRS without rewriting its stored text."""
    if crs_text.upper() in {"CRS:84", "OGC:CRS84", "URN:OGC:DEF:CRS:OGC:1.3:CRS84"}:
        return "geographic"
    try:
        from pyproj import CRS

        crs = CRS.from_user_input(crs_text)
    except Exception:
        return None
    if crs.is_geographic:
        return "geographic"
    if crs.is_projected:
        return "projected"
    return None


@lru_cache(maxsize=256)
def _wgs84_transformer(crs_text: str):
    from pyproj import Transformer

    return Transformer.from_crs(crs_text, "EPSG:4326", always_xy=True)


def _normalized_wgs84_coverage(
    crs: Any, bbox: Any,
) -> tuple[float, float, float, float] | None:
    """Normalize planning coverage to WGS84 while preserving the source CRS.

    Asset catalogs store coverage bounds in WGS84 and keep the native pixel CRS
    separately (for example UTM ``EPSG:32649`` for GF-1 ARD). Accept that
    normalized coverage as-is. If projected bounds outside the WGS84 domain are
    supplied, densify and transform them for planning; never rewrite the
    caller's source metadata.
    """
    if not isinstance(crs, str) or not crs or crs != crs.strip() or len(crs) > 256:
        return None
    if not isinstance(bbox, (list, tuple)) or len(bbox) != 4:
        return None
    try:
        min_x, min_y, max_x, max_y = (float(value) for value in bbox)
    except (TypeError, ValueError):
        return None
    if (
        not all(isfinite(value) for value in (min_x, min_y, max_x, max_y))
        or not (min_x < max_x and min_y < max_y)
    ):
        return None
    mode = _source_crs_mode(crs)
    if mode is None:
        return None
    if -180 <= min_x < max_x <= 180 and -90 <= min_y < max_y <= 90:
        return min_x, min_y, max_x, max_y
    if mode != "projected":
        return None
    try:
        west, south, east, north = _wgs84_transformer(crs).transform_bounds(
            min_x, min_y, max_x, max_y, densify_pts=21,
        )
    except Exception:
        return None
    try:
        west, south, east, north = float(west), float(south), float(east), float(north)
    except (TypeError, ValueError):
        return None
    if (
        not all(isfinite(value) for value in (west, south, east, north))
        or not (-180 <= west < east <= 180 and -90 <= south < north <= 90)
    ):
        return None
    return west, south, east, north


def _digest(value: object) -> str:
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and 0 < len(value) <= 256 and value == value.strip() else None


@dataclass(frozen=True)
class VerifiedMicrobatchPrincipal:
    owner: str
    authority_fingerprint: str
    realm: str
    expires_at: datetime


def principal_from_verified_oauth(
    claims: dict[str, Any], *, verified_role: str, profile: MicrobatchProfile, now: datetime,
) -> VerifiedMicrobatchPrincipal | None:
    """Call only after signature/expiry validation by the real OAuth middleware.

    The signed authorization_version is an explicit issuer contract, not a role
    inferred from username or a user-supplied cohort identifier.
    """
    owner = _text(claims.get("username"))
    subject = _text(claims.get("sub"))
    auth_version = _text(claims.get("authorization_version"))
    claimed_aud = claims.get("aud")
    audience_matches = claimed_aud == profile.audience or (
        isinstance(claimed_aud, list) and all(isinstance(item, str) for item in claimed_aud)
        and claimed_aud == [profile.audience]
    )
    exp = claims.get("exp")
    nbf = claims.get("nbf")
    if (
        not owner or not subject or not auth_version or claims.get("iss") != profile.issuer
        or claims.get("tenant_id") != profile.tenant or not audience_matches
        or not is_admin_role(verified_role) or type(exp) is not int
        or ("nbf" in claims and (type(nbf) is not int or nbf > now.timestamp()))
    ):
        return None
    try:
        expires_at = datetime.fromtimestamp(exp, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None
    if expires_at <= now:
        return None
    return VerifiedMicrobatchPrincipal(
        owner=owner,
        authority_fingerprint=_digest(["oauth-v1", profile.realm(), subject, "ADMIN", auth_version]),
        realm=profile.realm(),
        expires_at=expires_at,
    )


@dataclass(frozen=True)
class MicrobatchProfile:
    bucket: str
    execution_epoch: str
    issuer: str
    audience: str
    tenant: str

    def __post_init__(self) -> None:
        if not _VERSION.fullmatch(self.execution_epoch) or not _VERSION.fullmatch(self.bucket):
            raise ValueError("microbatch requires an explicit bucket and execution epoch")
        if not all(_text(text) for text in (self.issuer, self.audience, self.tenant)):
            raise ValueError("microbatch requires an explicit OAuth issuer, audience and single tenant")

    def realm(self) -> str:
        return _digest([self.issuer, self.audience, self.tenant])


def configured_capture() -> MicrobatchProfile | None:
    if os.environ.get("CUBE_WEB_MICROBATCH_CAPTURE") != "1":
        return None
    try:
        return MicrobatchProfile(
            bucket=os.environ.get("CUBE_WEB_MICROBATCH_SOURCE_BUCKET", ""),
            execution_epoch=os.environ.get("CUBE_WEB_MICROBATCH_EXECUTION_EPOCH", ""),
            issuer=os.environ.get("CUBE_WEB_MICROBATCH_ISSUER", ""),
            audience=os.environ.get("CUBE_WEB_MICROBATCH_AUDIENCE", ""),
            tenant=os.environ.get("CUBE_WEB_MICROBATCH_TENANT", ""),
        )
    except ValueError:
        return None


@dataclass(frozen=True)
class MicrobatchEligibility:
    task_id: str
    owner: str
    authority: str
    expires_at: datetime
    dataset_id: str
    scene_id: str
    asset_id: str
    asset_uri: str
    checksum: str
    band_ids: tuple[str, ...]
    payload_digest: str
    execution: str
    catalog_revision: str
    catalog_scope: tuple[str, ...]
    cost: int

    def identity(self) -> list[Any]:
        return [self.task_id, self.payload_digest, self.catalog_revision, self.cost]


@dataclass(frozen=True)
class MicrobatchPlan:
    plan_id: str
    submission_id: str
    task_ids: tuple[str, ...]
    total_cost: int


def _eligible_payload(
    payload: dict[str, Any], profile: MicrobatchProfile,
) -> tuple[str, str, str, str, str, tuple[str, ...], str, int] | None:
    if payload.get("strict_partition_request") is not True or payload.get("_durable_dispatch") is not True:
        return None
    request = StrictPartitionRequest.model_validate({
        key: value for key, value in payload.items()
        if key not in {"strict_partition_request", "dataset_partitions", "_durable_dispatch"}
    })
    if len(request.datasets) != 1:
        return None
    dataset = request.datasets[0]
    settings = effective_dataset_request(request, dataset)
    if (
        dataset.data_type != "optical" or len(dataset.assets) != 1 or not 1 <= len(dataset.bands) <= 8
        or settings.partition_method != "logical" or settings.grid_type != "geohash"
    ):
        return None
    asset = dataset.assets[0]
    uri = asset.cog_uri
    scene_id = _text(asset.attributes.get("scene_id"))
    raw_band_ids = [_text(band.attributes.get("band_unit_id")) for band in dataset.bands]
    if (
        not scene_id or not uri or not uri.path or uri.host != profile.bucket or uri.port is not None
        or not uri.path.startswith("/") or any(
            part in (".", "..") or not _OBJECT_COMPONENT.fullmatch(part) for part in uri.path[1:].split("/")
        )
        or uri.query is not None or uri.fragment is not None or uri.username is not None or uri.password is not None
        or any(band_id is None for band_id in raw_band_ids) or len(set(raw_band_ids)) != len(raw_band_ids)
    ):
        return None
    band_ids = tuple(sorted(item for item in raw_band_ids if item is not None))
    coverage = _normalized_wgs84_coverage(asset.crs, asset.bbox)
    if coverage is None:
        return None
    min_x, min_y, max_x, max_y = coverage
    # The level's regular lon/lat grid bounds cell count for this bbox. Allow
    # two cells on each axis for edge intersections; do not trust request cost.
    total_bits = settings.requested_grid_level * 5
    x_step = 360 / (1 << ((total_bits + 1) // 2))
    y_step = 180 / (1 << (total_bits // 2))
    estimated_cells = (ceil((max_x - min_x) / x_step) + 2) * (ceil((max_y - min_y) / y_step) + 2)
    if not 1 <= estimated_cells <= _MAX_CELLS:
        return None
    execution = _digest([
        "logical-cog-optical-geohash-v1", profile.realm(), profile.execution_epoch, profile.bucket,
        settings.requested_grid_level, settings.cover_mode, settings.time_granularity,
        settings.worker_container_limit, settings.max_cells_per_asset,
        sorted((band.band_code, band.band_type) for band in dataset.bands),
    ])
    return (
        dataset.dataset_id, scene_id, asset.source_asset_id, str(uri), asset.checksum,
        band_ids, execution, estimated_cells * len(band_ids),
    )


def _catalog(
    cursor: Any, *, dataset_id: str, scene_id: str, asset_id: str, asset_uri: str, checksum: str,
    band_ids: tuple[str, ...], expected_payload: dict[str, Any] | None = None,
) -> tuple[tuple[str, ...], str] | None:
    cursor.execute(
        """
        SELECT extract(epoch FROM s.updated_at)::text, extract(epoch FROM a.updated_at)::text, a.cog_uri, a.checksum,
            ARRAY(SELECT r.role FROM dataset_role_restrictions r
                  WHERE r.dataset_id = s.dataset_id ORDER BY r.role),
            ARRAY(SELECT r.role || '|' || extract(epoch FROM r.created_at)::text FROM dataset_role_restrictions r
                  WHERE r.dataset_id = s.dataset_id ORDER BY r.role),
            ARRAY(SELECT b.band_unit_id FROM scene_bands b
                  WHERE b.scene_id = s.scene_id AND b.asset_id = a.asset_id
                    AND b.band_unit_id = ANY(%s::text[]) ORDER BY b.band_unit_id),
            ARRAY(SELECT to_json(ARRAY[
                         to_json(b.band_unit_id)::jsonb, to_json(b.band_code)::jsonb,
                         to_json(b.band_name)::jsonb, to_json(b.band_type)::jsonb,
                         to_json(b.unit)::jsonb, to_json(b.display_order)::jsonb,
                         b.attributes,
                         to_json(extract(epoch FROM b.created_at))::jsonb
                     ]::jsonb[])::jsonb::text
                  FROM scene_bands b
                  WHERE b.scene_id = s.scene_id AND b.asset_id = a.asset_id
                    AND b.band_unit_id = ANY(%s::text[]) ORDER BY b.band_unit_id),
            COALESCE(a.bbox,s.bbox), COALESCE(a.crs,s.crs),
            ARRAY(SELECT to_json(ARRAY[
                         to_json(b.band_unit_id)::jsonb, to_json(b.band_code)::jsonb,
                         to_json(COALESCE(b.band_name,b.band_code))::jsonb,
                         to_json(COALESCE(b.band_type,'spectral'))::jsonb,
                         to_json(b.unit)::jsonb, to_json(b.display_order)::jsonb,
                         b.attributes || json_build_object('band_unit_id',b.band_unit_id)::jsonb
                     ]::jsonb[])::jsonb::text
                  FROM scene_bands b
                  WHERE b.scene_id = s.scene_id AND b.asset_id = a.asset_id
                    AND b.band_unit_id = ANY(%s::text[]) ORDER BY b.band_unit_id)
        FROM scenes s JOIN scene_assets a USING (scene_id)
        WHERE s.dataset_id = %s AND s.scene_id = %s AND a.asset_id = %s
          AND a.asset_role = 'data' AND a.source_kind = 'cog' AND a.source_format = 'cog'
        """,
        (list(band_ids), list(band_ids), list(band_ids), dataset_id, scene_id, asset_id),
    )
    row = cursor.fetchone()
    if row is None or row[2] != asset_uri or row[3] != checksum or tuple(row[6]) != band_ids:
        return None
    if expected_payload is not None:
        dataset = expected_payload["datasets"][0]
        asset = dataset["assets"][0]
        expected_bands = [
            [band["attributes"]["band_unit_id"], band["band_code"], band["band_name"],
             band["band_type"], band["unit"], band["display_order"], band["attributes"]]
            for band in sorted(dataset["bands"], key=lambda entry: entry["attributes"]["band_unit_id"])
        ]
        if row[8] != asset["bbox"] or row[9] != asset["crs"] or [json.loads(item) for item in row[10]] != expected_bands:
            return None
    scope = tuple(row[4])
    if "ADMIN" in scope:
        return None
    return scope, _digest([row[0], row[1], asset_uri, checksum, row[5], row[7]])


def capture_eligible_scene(
    cursor: Any, *, task_id: str, partition_run_id: str, principal: VerifiedMicrobatchPrincipal,
    profile: MicrobatchProfile,
) -> bool:
    """Capture exact facts inside existing atomic Web scene binding, or do nothing."""
    if principal.realm != profile.realm():
        return False
    cursor.execute(
        """
        SELECT a.payload FROM partition_job_attempts a
        JOIN partition_runs r ON r.partition_run_id = a.batch_id
        JOIN partition_dispatch_queue q ON q.task_id = a.task_id
        WHERE a.task_id = %s AND a.batch_id = %s AND a.status = 'queued' AND a.operation = 'auto_run'
          AND a.requested_by = %s AND a.source_task_id IS NULL
          AND r.attributes ->> 'task_id' = a.task_id AND r.status = 'queued'
          AND q.reserved_at IS NULL AND q.released_at IS NULL
          AND %s > clock_timestamp()
        """,
        (task_id, partition_run_id, principal.owner, principal.expires_at),
    )
    row = cursor.fetchone()
    if row is None or not isinstance(row[0], dict):
        return False
    payload = row[0]
    try:
        fields = _eligible_payload(payload, profile)
        digest = _digest(payload)
    except (TypeError, ValueError):
        return False
    if fields is None:
        return False
    dataset_id, scene_id, asset_id, uri, checksum, band_ids, execution, cost = fields
    cursor.execute(
        "SELECT dataset_id, scene_id FROM partition_run_scenes WHERE partition_run_id = %s",
        (partition_run_id,),
    )
    if cursor.fetchall() != [(dataset_id, scene_id)]:
        return False
    catalog = _catalog(
        cursor, dataset_id=dataset_id, scene_id=scene_id, asset_id=asset_id,
        asset_uri=uri, checksum=checksum, band_ids=band_ids, expected_payload=payload,
    )
    if catalog is None:
        return False
    scope, revision = catalog
    cursor.execute(
        """
        INSERT INTO partition_dispatch_microbatch_eligibility
          (task_id, owner, authority, expires_at, dataset_id, scene_id, asset_id, asset_uri,
           checksum, band_ids, payload_digest, execution, catalog_revision, catalog_scope, cost)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """,
        (task_id, principal.owner, principal.authority_fingerprint, principal.expires_at, dataset_id, scene_id,
         asset_id, uri, checksum, list(band_ids), digest, execution, revision, list(scope), cost),
    )
    return True


def apply_microbatch_schema(cursor: Any) -> None:
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS partition_dispatch_microbatch_eligibility (
          task_id TEXT PRIMARY KEY REFERENCES partition_dispatch_queue(task_id) ON DELETE CASCADE,
          owner TEXT NOT NULL, authority TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
          dataset_id TEXT NOT NULL, scene_id TEXT NOT NULL, asset_id TEXT NOT NULL,
          asset_uri TEXT NOT NULL, checksum TEXT NOT NULL, band_ids TEXT[] NOT NULL,
          payload_digest TEXT NOT NULL, execution TEXT NOT NULL, catalog_revision TEXT NOT NULL,
          catalog_scope TEXT[] NOT NULL, cost INTEGER NOT NULL CHECK (cost BETWEEN 1 AND 160000)
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS partition_dispatch_microbatch_plans (
          plan_id TEXT PRIMARY KEY, submission_id TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL,
          task_ids TEXT[] NOT NULL, total_cost INTEGER NOT NULL CHECK (total_cost > 0),
          created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
        )
        """
    )


def ensure_microbatch_schema(store: PostgresPartitionJobStore) -> None:
    """Install inert metadata only for explicitly opted-in capture or planning."""
    store.ensure_dispatch_schema()

    def installed(cursor: Any) -> bool:
        cursor.execute(
            "SELECT count(*) = 2 FROM information_schema.tables WHERE table_schema = current_schema() "
            "AND table_name IN ('partition_dispatch_microbatch_eligibility','partition_dispatch_microbatch_plans')"
        )
        return bool(cursor.fetchone()[0])

    with store._connect() as connection, connection.cursor() as cursor:
        if not installed(cursor):
            cursor.execute("SELECT singleton FROM partition_domain_schema_version WHERE singleton = TRUE FOR UPDATE")
            if not installed(cursor):
                apply_microbatch_schema(cursor)


def read_eligible_members(
    cursor: Any, task_ids: tuple[str, ...], profile: MicrobatchProfile, *, max_cost: int,
) -> tuple[MicrobatchEligibility, ...] | None:
    if type(max_cost) is not int or not 1 <= max_cost <= _MAX_MEMBERS * _MAX_ASSETS_COST:
        raise ValueError("microbatch cost bound is invalid")
    if not 2 <= len(task_ids) <= _MAX_MEMBERS or len(set(task_ids)) != len(task_ids):
        return None
    cursor.execute(
        """
        SELECT e.task_id,e.owner,e.authority,e.expires_at,e.dataset_id,e.scene_id,e.asset_id,e.asset_uri,
          e.checksum,e.band_ids,e.payload_digest,e.execution,e.catalog_revision,e.catalog_scope,e.cost,a.payload
        FROM partition_dispatch_microbatch_eligibility e
        JOIN partition_dispatch_queue q ON q.task_id = e.task_id
        JOIN partition_job_attempts a ON a.task_id = e.task_id AND a.requested_by = e.owner
        JOIN partition_runs r ON r.partition_run_id = a.batch_id AND r.attributes ->> 'task_id' = a.task_id
        WHERE e.task_id = ANY(%s::text[]) AND e.expires_at > clock_timestamp()
          AND q.reserved_at IS NULL AND q.released_at IS NULL AND r.status = 'queued' AND a.status = 'queued'
          AND q.next_check_at <= clock_timestamp()
          AND (q.lease_expires_at IS NULL OR q.lease_expires_at <= clock_timestamp())
        ORDER BY q.created_at, q.task_id
        """,
        (list(task_ids),),
    )
    rows = cursor.fetchall()
    if len(rows) != len(task_ids):
        return None
    items = []
    for row in rows:
        item = MicrobatchEligibility(
            row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7],
            row[8], tuple(row[9]), row[10], row[11], row[12], tuple(row[13]), row[14],
        )
        try:
            if _digest(row[15]) != item.payload_digest or _eligible_payload(row[15], profile) != (
                item.dataset_id, item.scene_id, item.asset_id, item.asset_uri, item.checksum,
                item.band_ids, item.execution, item.cost,
            ):
                return None
        except (TypeError, ValueError):
            return None
        catalog = _catalog(
            cursor, dataset_id=item.dataset_id, scene_id=item.scene_id, asset_id=item.asset_id,
            asset_uri=item.asset_uri, checksum=item.checksum, band_ids=item.band_ids, expected_payload=row[15],
        )
        if catalog != (item.catalog_scope, item.catalog_revision):
            return None
        items.append(item)
    anchor = items[0]
    if any(
        (item.owner, item.authority, item.execution, item.catalog_scope)
        != (anchor.owner, anchor.authority, anchor.execution, anchor.catalog_scope)
        for item in items
    ):
        return None
    if len({item.dataset_id for item in items}) != len(items) or len(
        {item.asset_uri for item in items}
    ) != len(items):
        return None  # shared writes/sources are outside this first contract
    if sum(item.cost for item in items) > max_cost:
        return None
    return tuple(items)


def microbatch_plan(items: tuple[MicrobatchEligibility, ...]) -> tuple[MicrobatchPlan, str]:
    anchor = items[0]
    member_ids = tuple(item.task_id for item in items)
    fingerprint = _digest(["microbatch-plan-v1", anchor.authority, anchor.execution, [i.identity() for i in items]])
    plan_id = f"microbatch-{fingerprint}"
    return MicrobatchPlan(plan_id, f"partition-{plan_id}", member_ids, sum(item.cost for item in items)), fingerprint


def propose_microbatch(
    store: PostgresPartitionJobStore, task_ids: tuple[str, ...], *, profile: MicrobatchProfile, max_cost: int,
) -> MicrobatchPlan | None:
    """Persist a replayable identity for an exact set of non-reserved members.

    This is advisory; proposals never confer exclusivity or execute any work.
    All conditions must be revalidated in the future atomic reservation path.
    """
    ensure_microbatch_schema(store)
    with store._connect() as conn, conn.cursor() as cursor:
        items = read_eligible_members(cursor, task_ids, profile, max_cost=max_cost)
        if items is None:
            return None
        plan, fingerprint = microbatch_plan(items)
        # MERGE is portable across PostgreSQL and openGauss (which lacks
        # INSERT ... ON CONFLICT). A concurrent first proposal can still race
        # the unique primary key, so ignore only that duplicate-winner error.
        try:
            cursor.execute(
                """
                MERGE INTO partition_dispatch_microbatch_plans target
                USING (
                  SELECT %s::text AS plan_id, %s::text AS submission_id,
                         %s::text AS fingerprint, %s::text[] AS task_ids,
                         %s::integer AS total_cost
                ) source
                ON (target.plan_id = source.plan_id)
                WHEN NOT MATCHED THEN INSERT
                  (plan_id, submission_id, fingerprint, task_ids, total_cost)
                VALUES
                  (source.plan_id, source.submission_id, source.fingerprint,
                   source.task_ids, source.total_cost)
                """,
                (plan.plan_id, plan.submission_id, fingerprint, list(plan.task_ids), plan.total_cost),
            )
        except Exception as error:
            from psycopg.errors import UniqueViolation

            if not isinstance(error, UniqueViolation):
                raise
            conn.rollback()
        return plan
