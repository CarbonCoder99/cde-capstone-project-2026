import io
from datetime import date

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from cde_capstone_project.raw_writer import (
    METADATA_COLUMNS,
    add_metadata,
    partition_prefix,
    write_raw,
)

BUCKET = "test-raw"
LOAD_DATE = date(2026, 10, 5)


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="eu-central-1")
        client.create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"}
        )
        yield client


def make_table(n=3):
    return pa.table({"id": list(range(n)), "name": [f"n{i}" for i in range(n)]})


def write(s3, table, load_date=LOAD_DATE, entity="orders"):
    return write_raw(
        table,
        bucket=BUCKET,
        source="postgres",
        entity=entity,
        load_date=load_date,
        source_object=f"public.{entity}",
        batch_id="batch1",
        s3_client=s3,
    )


def keys(s3):
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="raw/")
    return sorted(o["Key"] for o in resp.get("Contents", []))


def read(s3, key):
    return pq.read_table(io.BytesIO(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))


def test_add_metadata_adds_all_columns_with_correct_values():
    out = add_metadata(
        make_table(2),
        source_system="postgres",
        source_object="public.orders",
        batch_id="b1",
        load_date=LOAD_DATE,
    )
    assert out.column_names[-5:] == METADATA_COLUMNS
    row = out.to_pylist()[0]
    assert row["_batch_id"] == "b1"
    assert row["_source_system"] == "postgres"
    assert row["_source_object"] == "public.orders"
    assert row["_load_date"] == LOAD_DATE
    assert row["_loaded_at"].tzinfo is not None  # timezone-aware UTC


def test_add_metadata_rejects_reserved_column_names():
    bad = pa.table({"_batch_id": ["x"]})
    with pytest.raises(ValueError):
        add_metadata(bad, source_system="s", source_object="o", batch_id="b", load_date=LOAD_DATE)


def test_write_creates_expected_key_and_rows(s3):
    result = write(s3, make_table(3))
    expected = partition_prefix("postgres", "orders", LOAD_DATE) + "part-0000.parquet"
    assert result.key == expected
    assert keys(s3) == [expected]
    assert read(s3, expected).num_rows == 3


def test_rerun_is_idempotent(s3):
    write(s3, make_table(3))
    write(s3, make_table(3))
    assert len(keys(s3)) == 1
    assert read(s3, keys(s3)[0]).num_rows == 3  # not 6


def test_rerun_with_fewer_rows_replaces_partition(s3):
    write(s3, make_table(5))
    write(s3, make_table(2))
    assert read(s3, keys(s3)[0]).num_rows == 2


def test_zero_rows_clears_partition(s3):
    write(s3, make_table(3))
    result = write(s3, make_table(0))
    assert result.key is None
    assert keys(s3) == []


def test_stale_files_in_partition_are_pruned(s3):
    prefix = partition_prefix("postgres", "orders", LOAD_DATE)
    s3.put_object(Bucket=BUCKET, Key=prefix + "leftover.parquet", Body=b"old")
    result = write(s3, make_table(1))
    assert result.pruned == 1
    assert keys(s3) == [prefix + "part-0000.parquet"]


def test_other_partitions_and_entities_are_untouched(s3):
    write(s3, make_table(1), load_date=date(2026, 10, 4))
    write(s3, make_table(1), entity="payments")
    write(s3, make_table(1))  # target partition
    write(s3, make_table(0))  # clear only the target partition
    remaining = keys(s3)
    assert len(remaining) == 2
    assert any("load_date=2026-10-04" in k for k in remaining)
    assert any("/payments/" in k for k in remaining)