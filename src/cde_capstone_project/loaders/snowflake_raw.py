"""Load the S3 raw zone into Snowflake's RAW schema.

For every raw partition  raw/<source>/<entity>/load_date=D/part-0000.parquet  the loader:
  1. makes sure the target table exists and has every column in the file (new columns are added)
  2. PUTs the file to an internal stage (no AWS<->Snowflake trust needed)
  3. in ONE transaction: DELETE the rows of that load_date, COPY INTO the table, check that the
     table row count equals the Parquet file's row count, write an audit row, COMMIT.
     Any failure (or a count mismatch) ROLLs BACK, so the table never holds a half-loaded day.

Re-running a partition therefore replaces it (idempotent). If the raw partition has been cleared
(zero rows), its rows are removed from the table too, so Snowflake always mirrors the raw zone.

Tables are named <SOURCE>_<ENTITY>, e.g. RAW.POSTGRES_ORDERS, RAW.S3_APP_EVENTS,
RAW.GSHEETS_SUPPORT_REFUNDS_DISPUTES. All timestamps are UTC (stored as TIMESTAMP_NTZ).
RAW.LOAD_AUDIT records every load (rows, S3 key, extractor batch id) for troubleshooting.

Manual run:
    python -m cde_capstone_project.loaders.snowflake_raw --date 2026-10-01 --sources postgres
    python -m cde_capstone_project.loaders.snowflake_raw --date 2026-10-05 --entities app_events,orders
"""
import argparse
import io
import re
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import date
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from cde_capstone_project.config import (
    SnowflakeSettings,
    get_settings,
    get_snowflake_settings,
)
from cde_capstone_project.extractors import gsheets as gsheets_extractor
from cde_capstone_project.extractors import postgres as postgres_extractor
from cde_capstone_project.extractors import s3_events as s3_extractor
from cde_capstone_project.logging_setup import get_logger
from cde_capstone_project.raw_writer import PART_NAME, partition_prefix

log = get_logger(__name__)

STAGE = "RAW_STAGE"
AUDIT_TABLE = "LOAD_AUDIT"
SOURCES = {
    "postgres": [t.name for t in postgres_extractor.TABLES],
    "s3": list(s3_extractor.ENTITIES),
    "gsheets": [s.entity for s in gsheets_extractor.SHEET_SPECS.values()],
}
_IDENT = re.compile(r"^[A-Z_][A-Z0-9_]*$")


# --------------------------------------------------------------------------- #
# SQL builders (pure functions, unit tested)
# --------------------------------------------------------------------------- #
def ident(name: str) -> str:
    """Upper-case and validate an identifier; we never quote, so names stay case-insensitive."""
    up = name.upper()
    if not _IDENT.match(up):
        raise ValueError(f"Unsafe or unsupported SQL identifier: {name!r}")
    return up


def table_name(source: str, entity: str) -> str:
    return ident(f"{source}_{entity}")


def snowflake_type(arrow_type: pa.DataType) -> str:
    t = arrow_type
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "VARCHAR"
    if pa.types.is_boolean(t):
        return "BOOLEAN"
    if pa.types.is_integer(t):
        return "NUMBER(38,0)"
    if pa.types.is_floating(t):
        return "FLOAT"
    if pa.types.is_decimal(t):
        return f"NUMBER({t.precision},{t.scale})"
    if pa.types.is_date(t):
        return "DATE"
    if pa.types.is_timestamp(t):
        return "TIMESTAMP_NTZ(6)"  # UTC wall time, by convention for the whole platform
    raise NotImplementedError(f"No Snowflake type mapping for Arrow type {t}")


def column_defs(schema: pa.Schema) -> dict[str, str]:
    return {ident(f.name): snowflake_type(f.type) for f in schema}


def create_table_sql(sf_schema: str, table: str, schema: pa.Schema) -> str:
    cols = ",\n  ".join(f"{name} {typ}" for name, typ in column_defs(schema).items())
    return f"CREATE TABLE IF NOT EXISTS {ident(sf_schema)}.{table} (\n  {cols}\n)"


def add_column_sql(sf_schema: str, table: str, column: str, typ: str) -> str:
    return f"ALTER TABLE {ident(sf_schema)}.{table} ADD COLUMN {column} {typ}"


def stage_path(sf_schema: str, source: str, entity: str, day: date) -> str:
    # only letters, digits, '_' and '/': keeps the unquoted stage reference unambiguous
    return f"{ident(sf_schema)}.{STAGE}/{source}/{entity}/{day.strftime('%Y%m%d')}/"


def put_sql(local_file: Path, path: str) -> str:
    return f"PUT 'file://{local_file}' @{path} AUTO_COMPRESS = FALSE OVERWRITE = TRUE"


def copy_sql(sf_schema: str, table: str, path: str) -> str:
    return (
        f"COPY INTO {ident(sf_schema)}.{table} FROM @{path} "
        "FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
        "FORCE = TRUE ON_ERROR = ABORT_STATEMENT"
    )


def delete_sql(sf_schema: str, table: str) -> str:
    return f"DELETE FROM {ident(sf_schema)}.{table} WHERE _LOAD_DATE = %s"


def count_sql(sf_schema: str, table: str) -> str:
    return f"SELECT COUNT(*) FROM {ident(sf_schema)}.{table} WHERE _LOAD_DATE = %s"


def days_for(source: str, logical_date: date, lookback_days: int) -> list[date]:
    """S3 partitions are re-extracted with a lookback, so they are reloaded with it too."""
    if source == "s3":
        return s3_extractor.days_to_process(logical_date, lookback_days)
    return [logical_date]


# --------------------------------------------------------------------------- #
# Connection
# --------------------------------------------------------------------------- #
def connect(sf: SnowflakeSettings):
    import snowflake.connector
    from cryptography.hazmat.primitives import serialization

    if sf.private_key_pem:
        pem = sf.private_key_pem.encode()
    else:
        pem = Path(sf.private_key_path).expanduser().read_bytes()
    key = serialization.load_pem_private_key(pem, password=None)
    der = key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    return snowflake.connector.connect(
        account=sf.account,
        user=sf.user,
        private_key=der,
        role=sf.role,
        warehouse=sf.warehouse,
        database=sf.database,
        schema=sf.schema,
        session_parameters={"TIMEZONE": "UTC"},
    )


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #
@contextmanager
def transaction(cur):
    cur.execute("BEGIN")
    try:
        yield
    except BaseException:
        cur.execute("ROLLBACK")
        raise
    else:
        cur.execute("COMMIT")


def ensure_infrastructure(cur, sf_schema: str) -> None:
    schema = ident(sf_schema)
    cur.execute(f"CREATE STAGE IF NOT EXISTS {schema}.{STAGE} FILE_FORMAT = (TYPE = PARQUET)")
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {schema}.{AUDIT_TABLE} (SOURCE VARCHAR, ENTITY VARCHAR, LOAD_DATE DATE, "
        "ROWS_LOADED NUMBER(38,0), S3_KEY VARCHAR, EXTRACT_BATCH_ID VARCHAR, LOADED_AT TIMESTAMP_NTZ(6))"
    )


def existing_columns(cur, sf_schema: str, table: str) -> set[str]:
    cur.execute(
        "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
        (ident(sf_schema), table),
    )
    return {row[0].upper() for row in cur.fetchall()}


def ensure_table(cur, sf_schema: str, table: str, schema: pa.Schema) -> None:
    """Create the table, or add any column that appeared in the source since the last load."""
    have = existing_columns(cur, sf_schema, table)
    if not have:
        cur.execute(create_table_sql(sf_schema, table, schema))
        return
    for name, typ in column_defs(schema).items():
        if name not in have:
            log.warning("%s: new column %s (%s) found in the data; adding it to the table", table, name, typ)
            cur.execute(add_column_sql(sf_schema, table, name, typ))


def _audit(cur, sf_schema, source, entity, day, rows, key, batch_id):
    cur.execute(
        f"INSERT INTO {ident(sf_schema)}.{AUDIT_TABLE} "
        "SELECT %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ",
        (source, entity, day, rows, key, batch_id),
    )


def load_partition(
    conn, *, source: str, entity: str, day: date, raw_bucket: str, s3_client, sf_schema: str
) -> int:
    """Load one raw partition into Snowflake. Returns the number of rows now in the table for it."""
    started = time.monotonic()
    table = table_name(source, entity)
    key = partition_prefix(source, entity, day) + PART_NAME
    try:
        body = s3_client.get_object(Bucket=raw_bucket, Key=key)["Body"].read()
    except s3_client.exceptions.NoSuchKey:
        body = None

    with conn.cursor() as cur:
        if body is None:
            # Raw partition is empty/cleared: make Snowflake mirror it
            if not existing_columns(cur, sf_schema, table):
                log.info("%s day=%s: no raw file and no table yet; nothing to do", table, day)
                return 0
            with transaction(cur):
                cur.execute(delete_sql(sf_schema, table), (day,))
                _audit(cur, sf_schema, source, entity, day, 0, key, None)
            log.info("%s day=%s: raw partition empty; removed its rows from Snowflake", table, day)
            return 0

        parquet = pq.ParquetFile(io.BytesIO(body))
        expected = parquet.metadata.num_rows
        batch_id = parquet.read(columns=["_batch_id"]).column(0)[0].as_py()
        ensure_table(cur, sf_schema, table, parquet.schema_arrow)

        path = stage_path(sf_schema, source, entity, day)
        with tempfile.TemporaryDirectory() as tmp:
            local = Path(tmp) / PART_NAME
            local.write_bytes(body)
            cur.execute(put_sql(local, path))
            status = [r[6] for r in cur.fetchall()]
        if status != ["UPLOADED"]:
            raise RuntimeError(f"{table} day={day}: PUT to the internal stage returned {status}")

        with transaction(cur):
            cur.execute(delete_sql(sf_schema, table), (day,))
            cur.execute(copy_sql(sf_schema, table, path))
            cur.execute(count_sql(sf_schema, table), (day,))
            loaded = cur.fetchone()[0]
            if loaded != expected:
                raise RuntimeError(
                    f"{table} day={day}: row count mismatch "
                    f"(parquet has {expected}, table has {loaded}); rolled back"
                )
            _audit(cur, sf_schema, source, entity, day, loaded, key, batch_id)

        try:
            cur.execute(f"REMOVE @{path}")  # tidy up; the data is safely in the table
        except Exception:  # noqa: BLE001
            log.warning("%s day=%s: could not remove staged file (harmless)", table, day)

    log.info("%s day=%s: loaded rows=%s seconds=%.1f", table, day, loaded, time.monotonic() - started)
    return loaded


def select_targets(sources: list[str] | None, entities: list[str] | None) -> list[tuple[str, str]]:
    for s in sources or []:
        if s not in SOURCES:
            raise ValueError(f"unknown source {s!r}; choose from {sorted(SOURCES)}")
    known = {e for ents in SOURCES.values() for e in ents}
    for e in entities or []:
        if e not in known:
            raise ValueError(f"unknown entity {e!r}; choose from {sorted(known)}")
    return [
        (s, e)
        for s, ents in SOURCES.items()
        if not sources or s in sources
        for e in ents
        if not entities or e in entities
    ]


def run(
    logical_date: date,
    *,
    sources: list[str] | None = None,
    entities: list[str] | None = None,
    lookback_days: int | None = None,
    conn=None,
    s3_client=None,
    raw_bucket: str | None = None,
    sf: SnowflakeSettings | None = None,
) -> dict[str, int]:
    """Load the selected raw partitions. Raises at the end if any partition failed."""
    settings = get_settings() if (raw_bucket is None or lookback_days is None) else None
    raw_bucket = raw_bucket or settings.raw_bucket
    lookback = settings.s3_lookback_days if lookback_days is None else lookback_days
    s3 = s3_client or boto3.client("s3", region_name=settings.aws_region if settings else None)
    sf = sf or (None if conn else get_snowflake_settings())
    sf_schema = sf.schema if sf else "RAW"
    own_conn = conn is None
    conn = conn or connect(sf)

    results, failed = {}, []
    try:
        with conn.cursor() as cur:
            ensure_infrastructure(cur, sf_schema)
        for source, entity in select_targets(sources, entities):
            for day in days_for(source, logical_date, lookback):
                label = f"{source}.{entity}/{day.isoformat()}"
                try:
                    results[label] = load_partition(
                        conn, source=source, entity=entity, day=day,
                        raw_bucket=raw_bucket, s3_client=s3, sf_schema=sf_schema,
                    )
                except Exception:
                    log.exception("snowflake load FAILED for %s", label)
                    failed.append(label)
    finally:
        if own_conn:
            conn.close()

    if failed:
        raise RuntimeError(f"Snowflake load failed for: {', '.join(failed)}")
    return results


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Load the S3 raw zone into Snowflake RAW.")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="logical date, YYYY-MM-DD")
    parser.add_argument("--sources", default="", help="comma-separated: postgres,s3,gsheets (default: all)")
    parser.add_argument("--entities", default="", help="comma-separated entity names (default: all)")
    parser.add_argument("--lookback", type=int, default=None, help="extra earlier days for S3 entities")
    args = parser.parse_args(argv)

    sources = [s.strip() for s in args.sources.split(",") if s.strip()]
    entities = [e.strip() for e in args.entities.split(",") if e.strip()]
    try:
        select_targets(sources, entities)
    except ValueError as exc:
        parser.error(str(exc))
    try:
        run(args.date, sources=sources or None, entities=entities or None, lookback_days=args.lookback)
    except Exception:
        log.exception("snowflake load run failed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())