"""Copy the partitioned Parquet event/telemetry files from the source lake to our raw zone.

Source layout (read-only for us):
    s3://<source_bucket>/cde_capstone_project/<entity>/year=YYYY/month=MM/day=DD/part-*.parquet

Raw layout (via raw_writer): the raw partition `load_date` is the SOURCE partition day, so
the raw zone mirrors the source one-to-one:
    raw/s3/<entity>/load_date=YYYY-MM-DD/part-0000.parquet

Late-arriving data: for logical date D we re-read the source partitions for
D-lookback ... D. Each is rewritten in place, so a file that shows up (or is corrected) a day
or two late is picked up automatically and re-running never duplicates anything.
Duplicate events/pings (retries) are NOT removed here; the raw zone keeps them as-is and
dbt staging de-duplicates on event_id / ping_id.

Manual run:
    python -m cde_capstone_project.extractors.s3_events --date 2026-10-05
    python -m cde_capstone_project.extractors.s3_events --date 2026-10-05 --lookback 3 --entities app_events
"""
import argparse
import io
import sys
import time
from datetime import date, timedelta

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from cde_capstone_project.config import Settings, get_settings
from cde_capstone_project.logging_setup import get_logger
from cde_capstone_project.raw_writer import WriteResult, new_batch_id, write_raw

log = get_logger(__name__)

SOURCE = "s3"
ENTITIES = ["app_events", "driver_gps_pings"]


def source_prefix(base_prefix: str, entity: str, day: date) -> str:
    """Hive-style partition folder, zero-padded exactly as in the source bucket."""
    return f"{base_prefix}{entity}/year={day.year:04d}/month={day.month:02d}/day={day.day:02d}/"


def days_to_process(logical_date: date, lookback_days: int) -> list[date]:
    """Oldest first: [D-lookback, ..., D]."""
    if lookback_days < 0:
        raise ValueError("lookback_days must be >= 0")
    return [logical_date - timedelta(days=n) for n in range(lookback_days, -1, -1)]


def read_source_partition(s3, bucket: str, prefix: str) -> tuple[pa.Table, list[str]]:
    """Read every non-empty .parquet object under `prefix` into one table (read-only)."""
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            if o["Key"].endswith(".parquet") and o["Size"] > 0:
                keys.append(o["Key"])
    keys.sort()
    tables = [pq.read_table(io.BytesIO(s3.get_object(Bucket=bucket, Key=k)["Body"].read())) for k in keys]
    if not tables:
        return pa.table({}), keys
    if len(tables) == 1:
        return tables[0], keys
    # Files in one partition may differ slightly (schema drift): missing columns become NULL
    return pa.concat_tables(tables, promote_options="default"), keys


def extract_partition(
    *,
    entity: str,
    day: date,
    source_bucket: str,
    source_base_prefix: str,
    raw_bucket: str,
    batch_id: str,
    s3_client,
    region: str | None = None,
) -> WriteResult:
    """Copy one source partition (one entity, one day) into the raw zone."""
    started = time.monotonic()
    prefix = source_prefix(source_base_prefix, entity, day)
    table, keys = read_source_partition(s3_client, source_bucket, prefix)
    log.info("s3.%s day=%s: read %s file(s), %s rows", entity, day, len(keys), table.num_rows)

    result = write_raw(
        table,
        bucket=raw_bucket,
        source=SOURCE,
        entity=entity,
        load_date=day,
        source_object=f"s3://{source_bucket}/{prefix}",
        batch_id=batch_id,
        s3_client=s3_client,
        region=region,
    )
    log.info("s3.%s day=%s: done rows=%s seconds=%.1f", entity, day, result.rows, time.monotonic() - started)
    return result


def run(
    logical_date: date,
    *,
    lookback_days: int | None = None,
    entities: list[str] | None = None,
    settings: Settings | None = None,
    s3_client=None,
) -> dict[str, WriteResult]:
    """Process the logical date plus its lookback days for each entity.

    A failure on one partition is logged with its traceback and does not stop the others;
    the run raises at the end so the orchestrator marks the task failed and retries.
    """
    settings = settings or get_settings()
    lookback = settings.s3_lookback_days if lookback_days is None else lookback_days
    s3 = s3_client or boto3.client("s3", region_name=settings.aws_region)
    batch_id = new_batch_id()
    results, failed = {}, []

    for entity in entities or ENTITIES:
        for day in days_to_process(logical_date, lookback):
            label = f"{entity}/{day.isoformat()}"
            try:
                results[label] = extract_partition(
                    entity=entity,
                    day=day,
                    source_bucket=settings.source_bucket,
                    source_base_prefix=settings.source_prefix,
                    raw_bucket=settings.raw_bucket,
                    batch_id=batch_id,
                    s3_client=s3,
                    region=settings.aws_region,
                )
            except Exception:
                log.exception("s3.%s: extract FAILED", label)
                failed.append(label)

    if failed:
        raise RuntimeError(f"S3 extract failed for: {', '.join(failed)}")
    return results


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Copy S3 event/telemetry partitions to the raw zone.")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="logical date, YYYY-MM-DD")
    parser.add_argument("--lookback", type=int, default=None, help="extra earlier days to re-read")
    parser.add_argument("--entities", default="", help="comma-separated (default: all)")
    args = parser.parse_args(argv)

    names = [e.strip() for e in args.entities.split(",") if e.strip()]
    unknown = [n for n in names if n not in ENTITIES]
    if unknown:
        parser.error(f"unknown entities: {unknown}; choose from {ENTITIES}")
    try:
        run(args.date, lookback_days=args.lookback, entities=names or None)
    except Exception:
        log.exception("s3 extract run failed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())