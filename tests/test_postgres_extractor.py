import io
from collections import namedtuple
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from cde_capstone_project.extractors.postgres import (
    TABLES_BY_NAME,
    build_query,
    daily_window,
    extract_to_raw,
    rows_to_arrow,
)

Col = namedtuple("Col", ["name", "type_code"])
utc = UTC
START = datetime(2026, 10, 5, tzinfo=utc)
END = datetime(2026, 10, 6, tzinfo=utc)

# --------------------------------------------------------------------------- #
# build_query
# --------------------------------------------------------------------------- #


def test_incremental_query_is_half_open_window():
    sql, params = build_query(TABLES_BY_NAME["orders"], "cde_capstone_project", START, END)
    assert '"updated_at" >= %s AND "updated_at" < %s' in sql
    assert sql.endswith('ORDER BY "updated_at", "order_id"')
    assert params == (START, END)


def test_initial_query_has_no_lower_bound():
    sql, params = build_query(TABLES_BY_NAME["users"], "s", None, END)
    assert ">=" not in sql
    assert '"updated_at" < %s' in sql
    assert params == (END,)


def test_append_table_uses_created_at():
    sql, _ = build_query(TABLES_BY_NAME["order_items"], "s", START, END)
    assert '"created_at" >= %s' in sql


def test_snapshot_query_has_no_filter():
    sql, params = build_query(TABLES_BY_NAME["restaurants"], "s", START, END)
    assert "WHERE" not in sql
    assert params == ()


def test_unsafe_schema_name_is_rejected():
    with pytest.raises(ValueError):
        build_query(TABLES_BY_NAME["orders"], 'x"; DROP TABLE users; --', START, END)


def test_daily_window():
    assert daily_window(date(2026, 10, 5)) == (START, END)
    assert daily_window(date(2026, 10, 5), initial=True) == (None, END)


# --------------------------------------------------------------------------- #
# rows_to_arrow
# --------------------------------------------------------------------------- #
DESC = [
    Col("order_id", 2950),  # uuid
    Col("subtotal_amount", 1700),  # numeric
    Col("placed_at", 1184),  # timestamptz
    Col("quantity", 23),  # int4
    Col("is_active", 16),  # bool
    Col("promo_code", 1043),  # varchar
]


def test_rows_to_arrow_maps_types_deterministically():
    rows = [("a1", Decimal("12.50"), datetime(2026, 10, 5, 12, 0, tzinfo=UTC), 2, True, "VIP25")]
    t = rows_to_arrow(DESC, rows)
    assert t.schema.field("order_id").type == pa.string()
    assert t.schema.field("subtotal_amount").type == pa.decimal128(18, 6)
    assert t.schema.field("placed_at").type == pa.timestamp("us", tz="UTC")
    assert t.schema.field("quantity").type == pa.int64()
    assert t.schema.field("is_active").type == pa.bool_()
    assert t.to_pylist()[0]["subtotal_amount"] == Decimal("12.50")


def test_rows_to_arrow_converts_other_timezones_to_utc():
    plus2 = timezone(timedelta(hours=2))
    t = rows_to_arrow([Col("ts", 1184)], [(datetime(2026, 10, 5, 14, 0, tzinfo=plus2),)])
    assert t.to_pylist()[0]["ts"] == datetime(2026, 10, 5, 12, 0, tzinfo=UTC)


def test_rows_to_arrow_keeps_nulls_and_nonstring_uuids():
    import uuid

    u = uuid.UUID("12345678-1234-5678-1234-567812345678")
    t = rows_to_arrow([Col("id", 2950), Col("promo", 1043)], [(u, None)])
    assert t.to_pylist() == [{"id": str(u), "promo": None}]


def test_zero_rows_still_gives_the_right_schema():
    t = rows_to_arrow(DESC, [])
    assert t.num_rows == 0
    assert t.schema.field("subtotal_amount").type == pa.decimal128(18, 6)


# --------------------------------------------------------------------------- #
# extract_to_raw with a fake connection + mocked S3
# --------------------------------------------------------------------------- #
class FakeCursor:
    def __init__(self, description, rows, log):
        self.description, self._rows, self._log = description, rows, log

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=()):
        self._log.append((sql, params))

    def fetchall(self):
        return self._rows


class FakeConn:
    def __init__(self, description, rows):
        self.description, self.rows, self.calls = description, rows, []

    def cursor(self):
        return FakeCursor(self.description, self.rows, self.calls)


BUCKET = "test-raw"


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="eu-central-1")
        client.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"})
        yield client


def run_extract(s3, conn):
    return extract_to_raw(
        conn,
        TABLES_BY_NAME["orders"],
        schema="cde_capstone_project",
        bucket=BUCKET,
        load_date=date(2026, 10, 5),
        window_start=START,
        window_end=END,
        batch_id="b1",
        s3_client=s3,
    )


def test_extract_writes_partition_with_metadata_and_runs_query_with_window(s3):
    rows = [("a1", Decimal("5.00"), START, 1, True, None), ("a2", Decimal("7.25"), START, 2, False, "VIP25")]
    conn = FakeConn(DESC, rows)
    result = run_extract(s3, conn)

    assert result.rows == 2
    assert conn.calls[0][1] == (START, END)
    table = pq.read_table(io.BytesIO(s3.get_object(Bucket=BUCKET, Key=result.key)["Body"].read()))
    assert table.num_rows == 2
    metadata = {"_batch_id", "_loaded_at", "_source_system", "_source_object", "_load_date"}
    assert metadata <= set(table.column_names)
    assert table.to_pylist()[0]["_source_object"] == "cde_capstone_project.orders"
    assert table.to_pylist()[0]["_source_system"] == "postgres"


def test_extract_rerun_is_idempotent(s3):
    rows = [("a1", Decimal("5.00"), START, 1, True, None)]
    run_extract(s3, FakeConn(DESC, rows))
    run_extract(s3, FakeConn(DESC, rows))
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET)["Contents"]]
    assert len(keys) == 1


def test_extract_with_no_rows_clears_the_partition(s3):
    run_extract(s3, FakeConn(DESC, [("a1", Decimal("5.00"), START, 1, True, None)]))
    result = run_extract(s3, FakeConn(DESC, []))
    assert result.rows == 0
    assert s3.list_objects_v2(Bucket=BUCKET).get("Contents") is None