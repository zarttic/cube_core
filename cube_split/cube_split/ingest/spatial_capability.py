"""PostGIS capability checks shared by ingest and deployment tooling.

The application never enables database extensions on its own.  A deployment
operator must explicitly prepare the target (normally an isolated) database
with ``cube_split.scripts.prepare_spatial_database`` before ingest runs.
"""

from __future__ import annotations

from typing import Any

# Functions used by rs_cube_cell_fact ingest/verification and the geometry
# migration.  Keep these names lowercase: PostgreSQL/openGauss store them
# lower-cased and lookup normalizes to lower(proname).
REQUIRED_SPATIAL_FUNCTIONS: tuple[str, ...] = (
    "st_geomfromgeojson",
    "st_setsrid",
    "st_srid",
    "st_isclosed",
    "st_exteriorring",
    "geometrytype",
    "st_isvalid",
    "st_npoints",
)

_FUNCTIONS_IN_SQL = ", ".join(f"'{name}'" for name in REQUIRED_SPATIAL_FUNCTIONS)

_LIGHTWEIGHT_CAPABILITY_SQL = f"""
    SELECT
      EXISTS (SELECT 1 FROM pg_type WHERE typname = 'geometry'),
      (SELECT count(DISTINCT lower(proname))
         FROM pg_proc
        WHERE lower(proname) IN ({_FUNCTIONS_IN_SQL}))
"""

_MISSING_MESSAGE = (
    "PostGIS spatial capability is required for rs_cube_cell_fact "
    "(geometry(Polygon,4326) and ST_* functions). Enable the postgis extension "
    "in the target database before ingest, for example: "
    "cube_split.scripts.prepare_spatial_database --execute "
    "--confirm-database <database>. The application does not create extensions automatically."
)


def require_ingest_spatial_capability(connection: Any) -> None:
    """Fail fast with an actionable error when PostGIS is absent.

    Only reads ``pg_type``/``pg_proc`` and never creates an extension.  This
    works on both PostgreSQL and openGauss.
    """
    with connection.cursor() as cursor:
        cursor.execute(_LIGHTWEIGHT_CAPABILITY_SQL)
        row = cursor.fetchone()
    geometry_type = bool(row[0]) if row else False
    function_count = int(row[1] or 0) if row and len(row) > 1 else 0
    if not geometry_type or function_count < len(REQUIRED_SPATIAL_FUNCTIONS):
        raise RuntimeError(_MISSING_MESSAGE)


def inspect_spatial_capability(connection: Any) -> dict[str, Any]:
    """Return a JSON-serializable report of PostGIS availability and readiness."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT current_database()")
        row = cursor.fetchone()
        database = str(row[0]) if row and row[0] is not None else ""

        cursor.execute("SELECT extversion FROM pg_extension WHERE extname = 'postgis'")
        row = cursor.fetchone()
        installed_version = str(row[0]) if row and row[0] is not None else None

        cursor.execute("SELECT default_version FROM pg_available_extensions WHERE name = 'postgis'")
        row = cursor.fetchone()
        available_version = str(row[0]) if row and row[0] is not None else None

        cursor.execute("SELECT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'geometry')")
        row = cursor.fetchone()
        geometry_type = bool(row[0]) if row else False

        cursor.execute(
            f"SELECT DISTINCT lower(proname) FROM pg_proc WHERE lower(proname) IN ({_FUNCTIONS_IN_SQL})"
        )
        found_functions = {str(row[0]) for row in cursor.fetchall() if row and row[0] is not None}

    missing_functions = [name for name in REQUIRED_SPATIAL_FUNCTIONS if name not in found_functions]
    return {
        "database": database,
        "postgis_installed": installed_version is not None,
        "postgis_version": installed_version,
        "postgis_available": available_version is not None,
        "available_version": available_version,
        "geometry_type": geometry_type,
        "missing_functions": missing_functions,
        "ready": bool(installed_version and geometry_type and not missing_functions),
    }


def create_postgis_extension(connection: Any) -> None:
    """Explicitly enable PostGIS in the already-confirmed target database."""
    with connection.cursor() as cursor:
        cursor.execute("CREATE EXTENSION IF NOT EXISTS postgis")
    commit = getattr(connection, "commit", None)
    if callable(commit):
        commit()
