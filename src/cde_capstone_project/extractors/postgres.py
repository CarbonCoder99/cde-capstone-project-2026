"""Extract the Supabase/Postgres tables to the raw zone.

Each run extracts a half-open time window [window_start, window_end) based on a cursor
column, so a re-run for the same window asks for exactly the same rows and the raw writer
replaces the partition (idempotent, and no stored watermark that could be lost or drift).

Modes
  incremental  rows whose updated_at falls in the window (mutable rows)
  append       rows whose created_at falls in the window (immutable rows)
  snapshot     the whole table, every run (small reference tables)

Initial load: pass window_start=None (CLI: --initial) for an unbounded lower edge. Needed
for the first run because e.g. most users were last updated long before the first window.

Manual run:
    python -m cde_capstone_project.extractors.postgres --date 2026-10-01 --initial
    python -m cde_capstone_project.extractors.postgres --date 2026-10-02 --tables orders,payments
"""
import argparse
import json
import re
import sys
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import boto3
import pyarrow as pa

from cde_capstone_project.config import Settings, get_settings
from cde_capstone_project.logging_setup import get_logger
from cde_capstone_project.raw_writer import WriteResult, new_batch_id, write_raw

log = get_logger(__name__)

SOURCE = "postgres"


@dataclass(frozen=True)
class TableSpec:
    name: str
    pk: str
    mode: str  # "incremental" | "append" | "snapshot"
    cursor_column: str | None = None


TABLES = [
    TableSpec("orders", "order_id", "incremental", "updated_at"),
    TableSpec("payments", "payment_id", "incremental", "updated_at"),
    TableSpec("users", "user_id", "incremental", "updated_at"),
    TableSpec("order_items", "order_item_id", "append", "created_at"),
    TableSpec("restaurants", "restaurant_id", "snapshot"),
    TableSpec("couriers", "courier_id", "snapshot"),
]
TABLES_BY_NAME = {t.name: t for t in TABLES}

# --- Postgres type OID -> Arrow type. Fixed types keep the Parquet schema identical every day.
_PG_TO_ARROW = {
    16: pa.bool_(),
    20: pa.int64(),
    21: pa.int64(),
    23: pa.int64(),
    700: pa.float64(),
    701: pa.float64(),
    1082: pa.date32(),
    1114: pa.timestamp("us"),
    1184: pa.timestamp("us", tz="UTC"),
    # numeric: money has 2 decimals, coordinates 6. decimal128(18,6) holds both exactly.
    1700: pa.decimal128(18, 6),
}
_JSON_OIDS = {114, 3802}
_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


# --------------------------------------------------------------------------- #
# Query building (pure functions, easy to test)
# --------------------------------------------------------------------------- #
def _ident(name: str) -> str:
    """Quote an identifier. Names come from our own constants/settings, but we validate anyway."""
    if not _IDENT.match(name):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return f'"{name}"'


def daily_window(load_date: date, initial: bool = False) -> tuple[datetime | None, datetime]:
    start = datetime.combine(load_date, datetime.min.time(), tzinfo=UTC)
    return (None if initial else start), start + timedelta(days=1)


def build_query(
    spec: TableSpec, schema: str, window_start: datetime | None, window_end: datetime
) -> tuple[str, tuple]:
    table = f"{_ident(schema)}.{_ident(spec.name)}"
    if spec.mode == "snapshot":
        return f"SELECT * FROM {table} ORDER BY {_ident(spec.pk)}", ()
    col = _ident(spec.cursor_column)
    order = f"ORDER BY {col}, {_ident(spec.pk)}"
    if window_start is None:
        return f"SELECT * FROM {table} WHERE {col} < %s {order}", (window_end,)
    return f"SELECT * FROM {table} WHERE {col} >= %s AND {col} < %s {order}", (window_start, window_end)


# --------------------------------------------------------------------------- #
# Rows -> Arrow
# --------------------------------------------------------------------------- #
def _convert(value, oid: int, arrow_type: pa.DataType):
    if value is None:
        return None
    if oid in _JSON_OIDS:
        return value if isinstance(value, str) else json.dumps(value, sort_keys=True)
    if pa.types.is_string(arrow_type) and not isinstance(value, str):
        return str(value)  # uuid, char, unknown types
    return value


def rows_to_arrow(description, rows) -> pa.Table:
    """Build an Arrow table with deterministic types from a DB-API cursor result."""
    arrays, names, unknown = [], [], []
    for i, col in enumerate(description):
        oid = col.type_code
        arrow_type = _PG_TO_ARROW.get(oid, pa.string())
        if oid not in _PG_TO_ARROW and oid not in _JSON_OIDS and oid not in (18, 19, 25, 1042, 1043, 2950):
            unknown.append(f"{col.name}(oid {oid})")
        values = [_convert(row[i], oid, arrow_type) for row in rows]
        arrays.append(pa.array(values, type=arrow_type))
        names.append(col.name)
    if unknown:
        log.warning("Columns with unmapped Postgres types were stored as strings: %s", unknown)
    return pa.Table.from_arrays(arrays, names=names)


# --------------------------------------------------------------------------- #
# Connection and extraction
# --------------------------------------------------------------------------- #
def connect(settings: Settings):
    """Open a read-only connection. Credentials come from SSM and are never logged."""
    import psycopg2

    ssm = boto3.client("ssm", region_name=settings.aws_region)
    param = ssm.get_parameter(Name=settings.supabase_ssm_param, WithDecryption=True)
    raw = param["Parameter"]["Value"].strip()

    if raw.lower().startswith("postgres"):  # a connection string
        conn = psycopg2.connect(raw, connect_timeout=15)
    else:
        c = json.loads(raw)

        def pick(*keys):
            return next((c[k] for k in keys if k in c), None)

        conn = psycopg2.connect(
            host=pick("host", "hostname"),
            port=pick("port") or 5432,
            dbname=pick("dbname", "database", "db_name") or "postgres",
            user=pick("user", "username"),
            password=pick("password"),
            sslmode="require",
            connect_timeout=15,
        )
    conn.set_session(readonly=True, autocommit=True)
    return conn


def extract_to_raw(
    conn,
    spec: TableSpec,
    *,
    schema: str,
    bucket: str,
    load_date: date,
    window_start: datetime | None,
    window_end: datetime,
    batch_id: str | None = None,
    s3_client=None,
    region: str | None = None,
) -> WriteResult:
    """Extract one table for one window and write it to the raw zone."""
    started = time.monotonic()
    window = f"[{window_start.isoformat() if window_start else 'beginning'}, {window_end.isoformat()})"
    log.info("postgres.%s: extract start mode=%s window=%s", spec.name, spec.mode, window)

    sql, params = build_query(spec, schema, window_start, window_end)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
        description = cur.description

    table = rows_to_arrow(description, rows)
    result = write_raw(
        table,
        bucket=bucket,
        source=SOURCE,
        entity=spec.name,
        load_date=load_date,
        source_object=f"{schema}.{spec.name}",
        batch_id=batch_id or new_batch_id(),
        s3_client=s3_client,
        region=region,
    )
    log.info(
        "postgres.%s: extract done rows=%s seconds=%.1f", spec.name, result.rows, time.monotonic() - started
    )
    return result


def run(
    load_date: date,
    *,
    initial: bool = False,
    tables: list[str] | None = None,
    settings: Settings | None = None,
) -> dict[str, WriteResult]:
    """Extract several tables for one logical date. Raises at the end if any table failed."""
    settings = settings or get_settings()
    specs = [TABLES_BY_NAME[t] for t in tables] if tables else TABLES
    window_start, window_end = daily_window(load_date, initial)
    batch_id = new_batch_id()
    results, failed = {}, []

    conn = connect(settings)
    try:
        for spec in specs:
            try:
                results[spec.name] = extract_to_raw(
                    conn,
                    spec,
                    schema=settings.pg_schema,
                    bucket=settings.raw_bucket,
                    load_date=load_date,
                    window_start=window_start,
                    window_end=window_end,
                    batch_id=batch_id,
                    region=settings.aws_region,
                )
            except Exception:
                log.exception("postgres.%s: extract FAILED", spec.name)
                failed.append(spec.name)
    finally:
        conn.close()

    if failed:
        raise RuntimeError(f"Postgres extract failed for: {', '.join(failed)}")
    return results


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Extract Postgres tables to the S3 raw zone.")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="logical date, YYYY-MM-DD")
    parser.add_argument("--initial", action="store_true", help="unbounded lower edge (first run only)")
    parser.add_argument("--tables", default="", help="comma-separated table names (default: all)")
    args = parser.parse_args(argv)

    names = [t.strip() for t in args.tables.split(",") if t.strip()]
    unknown = [n for n in names if n not in TABLES_BY_NAME]
    if unknown:
        parser.error(f"unknown tables: {unknown}; choose from {sorted(TABLES_BY_NAME)}")
    try:
        run(args.date, initial=args.initial, tables=names or None)
    except Exception:
        log.exception("postgres extract run failed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())