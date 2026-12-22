from datetime import UTC, date, datetime
from decimal import Decimal

import boto3
import pyarrow as pa
import pytest
from moto import mock_aws

from cde_capstone_project.config import SnowflakeSettings
from cde_capstone_project.loaders import snowflake_raw as L
from cde_capstone_project.raw_writer import write_raw

RAW = "raw-zone"
DAY = date(2026, 10, 1)
SF = SnowflakeSettings("org-acc", "svc", None, None)


# ----------------------------- fakes ----------------------------- #
class FakeCursor:
    def __init__(self, db):
        self.db, self._rows = db, []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        sql = " ".join(sql.split())
        self.db.statements.append((sql, params))
        up = sql.upper()
        if self.db.fail_on and self.db.fail_on in up:
            raise RuntimeError(f"simulated failure on {self.db.fail_on}")
        if "INFORMATION_SCHEMA.COLUMNS" in up:
            self._rows = [(c,) for c in self.db.existing.get(params[1], [])]
        elif up.startswith("PUT"):
            self._rows = [("src", "tgt", 1, 1, "NONE", "NONE", self.db.put_status, "")]
        elif up.startswith("SELECT COUNT(*)"):
            self._rows = [(self.db.count,)]
        else:
            self._rows = []

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0]


class FakeSnowflake:
    def __init__(self, existing=None, count=3, put_status="UPLOADED", fail_on=None):
        self.statements = []
        self.existing, self.count, self.put_status, self.fail_on = existing or {}, count, put_status, fail_on

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        pass

    # helpers for assertions
    def sql(self):
        return [s for s, _ in self.statements]

    def index(self, prefix):
        return next(i for i, s in enumerate(self.sql()) if s.upper().startswith(prefix))

    def has(self, prefix):
        return any(s.upper().startswith(prefix) for s in self.sql())


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="eu-central-1")
        client.create_bucket(Bucket=RAW, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"})
        yield client


def put_raw(s3, source="postgres", entity="orders", day=DAY, rows=3):
    placed = datetime(2026, 10, 1, tzinfo=UTC)
    table = pa.table(
        {
            "order_id": [f"o{i}" for i in range(rows)],
            "subtotal_amount": pa.array([Decimal("1.50")] * rows, pa.decimal128(18, 6)),
            "placed_at": pa.array([placed] * rows, pa.timestamp("us", tz="UTC")),
            "quantity": pa.array([1] * rows, pa.int64()),
            "is_active": pa.array([True] * rows),
        }
    )
    write_raw(table, bucket=RAW, source=source, entity=entity, load_date=day,
              source_object="t", batch_id="batch-xyz", s3_client=s3)


def load(s3, db, **kw):
    args = {"source": "postgres", "entity": "orders", "day": DAY, "raw_bucket": RAW,
            "s3_client": s3, "sf_schema": "RAW"}
    return L.load_partition(db, **{**args, **kw})


# ----------------------------- pure functions ----------------------------- #
def test_type_mapping():
    assert L.snowflake_type(pa.large_string()) == "VARCHAR"
    assert L.snowflake_type(pa.int64()) == "NUMBER(38,0)"
    assert L.snowflake_type(pa.float64()) == "FLOAT"
    assert L.snowflake_type(pa.bool_()) == "BOOLEAN"
    assert L.snowflake_type(pa.decimal128(18, 6)) == "NUMBER(18,6)"
    assert L.snowflake_type(pa.date32()) == "DATE"
    assert L.snowflake_type(pa.timestamp("us", tz="UTC")) == "TIMESTAMP_NTZ(6)"
    assert L.snowflake_type(pa.timestamp("us")) == "TIMESTAMP_NTZ(6)"
    with pytest.raises(NotImplementedError):
        L.snowflake_type(pa.list_(pa.int64()))


def test_identifiers_are_validated():
    assert L.table_name("postgres", "order_items") == "POSTGRES_ORDER_ITEMS"
    assert L.ident("_load_date") == "_LOAD_DATE"
    for bad in ('x"; drop table y; --', "a b", "1abc", "a-b"):
        with pytest.raises(ValueError):
            L.ident(bad)


def test_create_table_sql_lists_every_column_including_metadata(s3):
    put_raw(s3)
    import io

    import pyarrow.parquet as pq

    key = "raw/postgres/orders/load_date=2026-10-01/part-0000.parquet"
    schema = pq.ParquetFile(io.BytesIO(s3.get_object(Bucket=RAW, Key=key)["Body"].read())).schema_arrow
    sql = L.create_table_sql("RAW", "POSTGRES_ORDERS", schema)
    for fragment in ["ORDER_ID VARCHAR", "SUBTOTAL_AMOUNT NUMBER(18,6)", "PLACED_AT TIMESTAMP_NTZ(6)",
                     "QUANTITY NUMBER(38,0)", "IS_ACTIVE BOOLEAN", "_BATCH_ID VARCHAR",
                     "_LOADED_AT TIMESTAMP_NTZ(6)", "_LOAD_DATE DATE"]:
        assert fragment in sql
    assert sql.startswith("CREATE TABLE IF NOT EXISTS RAW.POSTGRES_ORDERS")


def test_stage_path_is_plain_and_days_for_uses_lookback_only_for_s3():
    assert L.stage_path("RAW", "postgres", "orders", DAY) == "RAW.RAW_STAGE/postgres/orders/20261001/"
    assert L.days_for("s3", date(2026, 10, 5), 2) == [date(2026, 10, 3), date(2026, 10, 4), date(2026, 10, 5)]
    assert L.days_for("postgres", date(2026, 10, 5), 2) == [date(2026, 10, 5)]


def test_select_targets():
    assert len(L.select_targets(None, None)) == 12  # 6 postgres + 2 s3 + 4 sheets
    assert L.select_targets(["s3"], None) == [("s3", "app_events"), ("s3", "driver_gps_pings")]
    assert L.select_targets(None, ["users"]) == [("postgres", "users")]
    with pytest.raises(ValueError):
        L.select_targets(["mysql"], None)
    with pytest.raises(ValueError):
        L.select_targets(None, ["nope"])


# ----------------------------- load_partition ----------------------------- #
def test_happy_path_runs_the_steps_in_order_inside_one_transaction(s3):
    put_raw(s3)
    db = FakeSnowflake(count=3)
    assert load(s3, db) == 3

    order = [db.index(p) for p in ("CREATE TABLE", "PUT", "BEGIN", "DELETE", "COPY", "SELECT COUNT", "INSERT",
                                   "COMMIT", "REMOVE")]
    assert order == sorted(order)
    assert not db.has("ROLLBACK")

    sql = dict(db.statements)
    assert sql["DELETE FROM RAW.POSTGRES_ORDERS WHERE _LOAD_DATE = %s"] == (DAY,)
    copy = next(s for s in db.sql() if s.startswith("COPY INTO"))
    assert "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE" in copy and "FORCE = TRUE" in copy
    assert "@RAW.RAW_STAGE/postgres/orders/20261001/" in copy
    audit_params = next(p for s, p in db.statements if s.startswith("INSERT INTO RAW.LOAD_AUDIT"))
    assert audit_params == ("postgres", "orders", DAY, 3,
                            "raw/postgres/orders/load_date=2026-10-01/part-0000.parquet", "batch-xyz")


def test_row_count_mismatch_rolls_back_and_writes_no_audit_row(s3):
    put_raw(s3, rows=3)
    db = FakeSnowflake(count=2)  # Snowflake reports fewer rows than the file has
    with pytest.raises(RuntimeError, match="mismatch"):
        load(s3, db)
    assert db.has("ROLLBACK") and not db.has("COMMIT") and not db.has("INSERT")


def test_copy_failure_rolls_back(s3):
    put_raw(s3)
    db = FakeSnowflake(fail_on="COPY INTO")
    with pytest.raises(RuntimeError, match="simulated"):
        load(s3, db)
    assert db.has("ROLLBACK") and not db.has("COMMIT")


def test_failed_put_stops_before_any_table_change(s3):
    put_raw(s3)
    db = FakeSnowflake(put_status="FAILED")
    with pytest.raises(RuntimeError, match="PUT"):
        load(s3, db)
    assert not db.has("BEGIN") and not db.has("DELETE")


def test_new_source_column_is_added_to_an_existing_table(s3):
    put_raw(s3)
    # an older table that has no _LOAD_DATE column yet
    older_columns = ["ORDER_ID", "SUBTOTAL_AMOUNT", "PLACED_AT", "QUANTITY", "IS_ACTIVE",
                     "_BATCH_ID", "_LOADED_AT", "_SOURCE_SYSTEM", "_SOURCE_OBJECT"]
    existing = {"POSTGRES_ORDERS": older_columns}
    db = FakeSnowflake(existing=existing)
    load(s3, db)
    alters = [s for s in db.sql() if s.startswith("ALTER TABLE")]
    assert alters == ["ALTER TABLE RAW.POSTGRES_ORDERS ADD COLUMN _LOAD_DATE DATE"]
    assert not db.has("CREATE TABLE")


def test_cleared_raw_partition_removes_rows_when_table_exists(s3):
    db = FakeSnowflake(existing={"POSTGRES_ORDERS": ["ORDER_ID"]})
    assert load(s3, db) == 0  # no raw file in S3 for this day
    assert db.index("BEGIN") < db.index("DELETE") < db.index("INSERT") < db.index("COMMIT")
    audit_params = next(p for s, p in db.statements if s.startswith("INSERT INTO RAW.LOAD_AUDIT"))
    assert audit_params[3] == 0


def test_no_raw_file_and_no_table_does_nothing(s3):
    db = FakeSnowflake()
    assert load(s3, db) == 0
    assert not db.has("BEGIN") and not db.has("CREATE TABLE")


# ----------------------------- run ----------------------------- #
def run_loader(s3, db, **kw):
    args = {"conn": db, "s3_client": s3, "raw_bucket": RAW, "sf": SF, "lookback_days": 0}
    return L.run(DAY, **{**args, **kw})


def test_run_creates_stage_and_audit_table_first(s3):
    put_raw(s3)
    db = FakeSnowflake()
    run_loader(s3, db, entities=["orders"])
    assert db.sql()[0].startswith("CREATE STAGE IF NOT EXISTS RAW.RAW_STAGE")
    assert db.sql()[1].startswith("CREATE TABLE IF NOT EXISTS RAW.LOAD_AUDIT")


def test_one_failing_partition_does_not_stop_the_others_but_fails_the_run(s3):
    put_raw(s3, entity="orders")
    put_raw(s3, entity="restaurants")
    db = FakeSnowflake(fail_on="COPY INTO RAW.POSTGRES_ORDERS")
    with pytest.raises(RuntimeError, match="postgres.orders"):
        run_loader(s3, db, entities=["orders", "restaurants"])
    assert any(s.startswith("COPY INTO RAW.POSTGRES_RESTAURANTS") for s in db.sql())


def test_s3_entities_are_reloaded_with_their_lookback_days(s3):
    for d in (date(2026, 9, 29), date(2026, 9, 30), DAY):
        put_raw(s3, source="s3", entity="app_events", day=d)
    db = FakeSnowflake()
    results = run_loader(s3, db, sources=["s3"], entities=["app_events"], lookback_days=2)
    expected = ["s3.app_events/2026-09-29", "s3.app_events/2026-09-30", "s3.app_events/2026-10-01"]
    assert sorted(results) == expected