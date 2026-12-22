"""Write extracted data to the S3 raw zone as Parquet: idempotent, with load metadata.

Layout:
    raw/<source>/<entity>/load_date=YYYY-MM-DD/part-0000.parquet

Idempotency: a partition is identified by (source, entity, load_date). Writing it again
replaces whatever was there, so re-running a task for the same date never duplicates data:
  1. the new file is written under a FIXED name (an in-place overwrite),
  2. then any other object in that partition is deleted.
Writing first and pruning second means a failure part-way never leaves the partition empty.
If a re-run produces zero rows, the partition is cleared (the old rows are no longer valid).
"""
import io
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from cde_capstone_project.logging_setup import get_logger

log = get_logger(__name__)

METADATA_COLUMNS = ["_batch_id", "_loaded_at", "_source_system", "_source_object", "_load_date"]
PART_NAME = "part-0000.parquet"


@dataclass(frozen=True)
class WriteResult:
    key: str | None  # None when zero rows were written
    rows: int
    pruned: int  # stale objects removed from the partition


def new_batch_id() -> str:
    return uuid.uuid4().hex


def partition_prefix(source: str, entity: str, load_date: date) -> str:
    return f"raw/{source}/{entity}/load_date={load_date.isoformat()}/"


def add_metadata(
    table: pa.Table,
    *,
    source_system: str,
    source_object: str,
    batch_id: str,
    load_date: date,
    loaded_at: datetime | None = None,
) -> pa.Table:
    """Append the five lineage columns to every row. Raw data itself is never altered."""
    clash = set(METADATA_COLUMNS) & set(table.column_names)
    if clash:
        raise ValueError(f"Source data already contains reserved metadata columns: {sorted(clash)}")
    loaded_at = loaded_at or datetime.now(UTC)
    n = table.num_rows
    return (
        table.append_column("_batch_id", pa.array([batch_id] * n, pa.string()))
        .append_column("_loaded_at", pa.array([loaded_at] * n, pa.timestamp("us", tz="UTC")))
        .append_column("_source_system", pa.array([source_system] * n, pa.string()))
        .append_column("_source_object", pa.array([source_object] * n, pa.string()))
        .append_column("_load_date", pa.array([load_date] * n, pa.date32()))
    )


def _prune(s3, bucket: str, prefix: str, keep: str | None) -> int:
    """Delete every object under `prefix` except `keep`. Returns how many were removed."""
    stale = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        stale += [o["Key"] for o in page.get("Contents", []) if o["Key"] != keep]
    for i in range(0, len(stale), 1000):  # delete_objects accepts at most 1000 keys
        chunk = stale[i : i + 1000]
        s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in chunk], "Quiet": True})
    return len(stale)


def write_raw(
    table: pa.Table,
    *,
    bucket: str,
    source: str,
    entity: str,
    load_date: date,
    source_object: str,
    batch_id: str | None = None,
    s3_client=None,
    region: str | None = None,
) -> WriteResult:
    """Write one (source, entity, load_date) partition to the raw zone."""
    s3 = s3_client or boto3.client("s3", region_name=region)
    batch_id = batch_id or new_batch_id()
    prefix = partition_prefix(source, entity, load_date)

    if table.num_rows == 0:
        pruned = _prune(s3, bucket, prefix, keep=None)
        log.info("%s.%s load_date=%s: 0 rows extracted, partition cleared (%s objects removed)",
                 source, entity, load_date, pruned)
        return WriteResult(key=None, rows=0, pruned=pruned)

    table = add_metadata(
        table,
        source_system=source,
        source_object=source_object,
        batch_id=batch_id,
        load_date=load_date,
    )
    key = prefix + PART_NAME
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
    pruned = _prune(s3, bucket, prefix, keep=key)

    log.info("%s.%s load_date=%s: wrote %s rows to s3://%s/%s (batch=%s, pruned %s stale objects)",
             source, entity, load_date, table.num_rows, bucket, key, batch_id, pruned)
    return WriteResult(key=key, rows=table.num_rows, pruned=pruned)