import io
from datetime import date

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from cde_capstone_project.config import Settings
from cde_capstone_project.extractors.s3_events import (
    days_to_process,
    run,
    source_prefix,
)

SRC, RAW = "src-lake", "raw-zone"


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="eu-central-1")
        for b in (SRC, RAW):
            client.create_bucket(Bucket=b, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"})
        yield client


def settings(lookback=2):
    return Settings("eu-central-1", RAW, SRC, "cde_capstone_project/", "x", "s", s3_lookback_days=lookback)


def put_source(s3, entity, day, rows, name="part-000.snappy.parquet", cols=None):
    cols = cols or {"event_id": [f"{day.isoformat()}-{i}" for i in range(rows)]}
    buf = io.BytesIO()
    pq.write_table(pa.table(cols), buf)
    s3.put_object(Bucket=SRC, Key=source_prefix("cde_capstone_project/", entity, day) + name, Body=buf.getvalue())


def raw_keys(s3):
    return sorted(o["Key"] for o in s3.list_objects_v2(Bucket=RAW).get("Contents", []))


def raw_table(s3, key):
    return pq.read_table(io.BytesIO(s3.get_object(Bucket=RAW, Key=key)["Body"].read()))


def test_source_prefix_is_zero_padded_hive_style():
    assert source_prefix("cde_capstone_project/", "app_events", date(2026, 10, 1)) == (
        "cde_capstone_project/app_events/year=2026/month=10/day=01/"
    )


def test_days_to_process_is_oldest_first_and_validates():
    assert days_to_process(date(2026, 10, 5), 2) == [date(2026, 10, 3), date(2026, 10, 4), date(2026, 10, 5)]
    assert days_to_process(date(2026, 10, 5), 0) == [date(2026, 10, 5)]
    with pytest.raises(ValueError):
        days_to_process(date(2026, 10, 5), -1)


def test_partition_is_copied_with_metadata_and_mirrors_source_day(s3):
    put_source(s3, "app_events", date(2026, 10, 5), rows=4)
    run(date(2026, 10, 5), lookback_days=0, entities=["app_events"], settings=settings(), s3_client=s3)

    assert raw_keys(s3) == ["raw/s3/app_events/load_date=2026-10-05/part-0000.parquet"]
    row = raw_table(s3, raw_keys(s3)[0]).to_pylist()[0]
    assert row["_load_date"] == date(2026, 10, 5)
    assert row["_source_system"] == "s3"
    assert row["_source_object"] == f"s3://{SRC}/cde_capstone_project/app_events/year=2026/month=10/day=05/"


def test_multiple_files_in_one_partition_are_combined_and_junk_ignored(s3):
    day = date(2026, 10, 5)
    put_source(s3, "app_events", day, rows=3, name="part-000.parquet")
    newer = {"event_id": ["x", "y"], "extra": [1, 2]}
    put_source(s3, "app_events", day, rows=2, name="part-001.parquet", cols=newer)
    s3.put_object(Bucket=SRC, Key=source_prefix("cde_capstone_project/", "app_events", day) + "_SUCCESS", Body=b"")
    run(day, lookback_days=0, entities=["app_events"], settings=settings(), s3_client=s3)

    t = raw_table(s3, raw_keys(s3)[0])
    assert t.num_rows == 5
    assert "extra" in t.column_names  # schema drift: new column kept, NULL for older rows
    assert t.column("extra").null_count == 3


def test_missing_source_partition_writes_nothing(s3):
    run(date(2026, 10, 5), lookback_days=1, entities=["app_events"], settings=settings(), s3_client=s3)
    assert raw_keys(s3) == []


def test_lookback_picks_up_a_partition_that_arrives_late(s3):
    put_source(s3, "driver_gps_pings", date(2026, 10, 4), rows=2)
    run(date(2026, 10, 4), lookback_days=2, entities=["driver_gps_pings"], settings=settings(), s3_client=s3)
    assert len(raw_keys(s3)) == 1  # only Oct 4 exists so far

    # Oct 3's partition shows up AFTER the Oct 4 run; the Oct 5 run (lookback 2) must catch it
    put_source(s3, "driver_gps_pings", date(2026, 10, 3), rows=6)
    put_source(s3, "driver_gps_pings", date(2026, 10, 5), rows=1)
    run(date(2026, 10, 5), lookback_days=2, entities=["driver_gps_pings"], settings=settings(), s3_client=s3)

    keys = raw_keys(s3)
    assert [k.split("load_date=")[1][:10] for k in keys] == ["2026-10-03", "2026-10-04", "2026-10-05"]
    assert raw_table(s3, keys[0]).num_rows == 6


def test_corrected_source_file_replaces_the_old_copy(s3):
    day = date(2026, 10, 4)
    put_source(s3, "app_events", day, rows=5)
    run(day, lookback_days=0, entities=["app_events"], settings=settings(), s3_client=s3)
    put_source(s3, "app_events", day, rows=2)  # source rewritten with fewer rows
    run(day, lookback_days=0, entities=["app_events"], settings=settings(), s3_client=s3)
    assert raw_table(s3, raw_keys(s3)[0]).num_rows == 2


def test_rerun_is_idempotent_and_never_touches_the_source(s3):
    day = date(2026, 10, 5)
    put_source(s3, "app_events", day, rows=4)
    before = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=SRC)["Contents"])
    for _ in range(3):
        run(day, lookback_days=2, entities=["app_events"], settings=settings(), s3_client=s3)
    assert len(raw_keys(s3)) == 1
    assert raw_table(s3, raw_keys(s3)[0]).num_rows == 4
    assert sorted(o["Key"] for o in s3.list_objects_v2(Bucket=SRC)["Contents"]) == before


def test_failure_on_one_partition_does_not_stop_the_others_but_fails_the_run(s3):
    put_source(s3, "app_events", date(2026, 10, 4), rows=2)
    bad_key = source_prefix("cde_capstone_project/", "app_events", date(2026, 10, 5)) + "bad.parquet"
    s3.put_object(Bucket=SRC, Key=bad_key, Body=b"not parquet")  # a corrupt file on Oct 5
    with pytest.raises(RuntimeError, match="app_events/2026-10-05"):
        run(date(2026, 10, 5), lookback_days=1, entities=["app_events"], settings=settings(), s3_client=s3)
    assert any("load_date=2026-10-04" in k for k in raw_keys(s3))  # Oct 4 still loaded