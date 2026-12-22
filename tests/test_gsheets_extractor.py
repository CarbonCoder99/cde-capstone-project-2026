import io
from datetime import date

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from cde_capstone_project.config import Settings
from cde_capstone_project.extractors.gsheets import (
    SHEET_SPECS,
    SheetSchemaError,
    check_columns,
    normalize_headers,
    run,
    sheet_to_table,
)

RAW = "raw-zone"
LOAD_DATE = date(2026, 10, 1)

HEADERS = {
    "courier_shifts_incentives": ["shift_id", "courier_id", "city", "vehicle_type", "shift_start_ts",
                                  "shift_end_ts", "base_hourly_rate", "peak_bonus_per_order"],
    "marketing_campaigns_promos": ["campaign_promo_id", "campaign_name", "promo_code", "discount_type",
                                   "discount_value", "min_order_subtotal", "start_date", "end_date",
                                   "target_city"],
    "restuarant_commission_contracts": ["contract_id", "restaurant_id", "restaurant_name", "commission_pct",
                                        "onboarding_fee", "effective_from", "effective_to"],
    "support_refunds_disputes": ["ticket_id", "order_id", "reason", "refund_amount", "status", "created_at"],
}


class FakeWorksheet:
    title = "Sheet1"

    def __init__(self, values):
        self._values = values

    def get_all_values(self):
        return self._values


class FakeSpreadsheet:
    def __init__(self, title, values):
        self.title, self._values = title, values

    def worksheets(self):
        return [FakeWorksheet(self._values)]


class FakeClient:
    def __init__(self, sheets):
        self.sheets = sheets  # id -> FakeSpreadsheet

    def open_by_key(self, sheet_id):
        return self.sheets[sheet_id]


def make_sheet(title, rows=2):
    headers = HEADERS[title]
    data = [[f"{h}-{i}" for h in headers] for i in range(rows)]
    return FakeSpreadsheet(title, [headers, *data])


def all_four(rows=2):
    return {f"id-{i}": make_sheet(t, rows) for i, t in enumerate(HEADERS)}


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="eu-central-1")
        client.create_bucket(Bucket=RAW, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"})
        yield client


def settings_for(sheets):
    return Settings("eu-central-1", RAW, "x", "x/", "x", "s", google_sheet_ids=tuple(sheets))


def go(s3, sheets, **kw):
    return run(LOAD_DATE, settings=settings_for(sheets), s3_client=s3, client=FakeClient(sheets), **kw)


def raw_keys(s3):
    return sorted(o["Key"] for o in s3.list_objects_v2(Bucket=RAW).get("Contents", []))


def read(s3, key):
    return pq.read_table(io.BytesIO(s3.get_object(Bucket=RAW, Key=key)["Body"].read()))


# ------------------------------ pure helpers ------------------------------ #
def test_normalize_headers():
    assert normalize_headers([" Shift ID ", "Base-Hourly Rate", "city", "City", "", "2nd col"]) == [
        "shift_id", "base_hourly_rate", "city", "city_2", "col_5", "c_2nd_col"]


def test_sheet_to_table_is_all_strings_with_blank_to_null_and_ragged_rows_padded():
    values = [["id", "promo", "amount"], ["1", "save20", "15"], ["", "", ""], ["2", " ", "7"], ["3"]]
    table, stats = sheet_to_table(values)
    assert all(t == pa.string() for t in table.schema.types)
    assert table.to_pylist() == [
        {"id": "1", "promo": "save20", "amount": "15"},  # value case and digits untouched
        {"id": "2", "promo": None, "amount": "7"},
        {"id": "3", "promo": None, "amount": None},
    ]
    assert stats == {"blank_rows": 1, "ragged_rows": 1}


def test_empty_sheet_is_an_error_but_header_only_gives_zero_rows():
    with pytest.raises(SheetSchemaError):
        sheet_to_table([])
    table, _ = sheet_to_table([["a", "b"]])
    assert table.num_rows == 0 and table.column_names == ["a", "b"]


def test_check_columns_missing_raises_extra_is_returned():
    spec = SHEET_SPECS["support_refunds_disputes"]
    assert check_columns(spec, [*spec.expected_columns, "notes"]) == ["notes"]
    with pytest.raises(SheetSchemaError, match="refund_amount"):
        check_columns(spec, ["ticket_id", "order_id", "reason", "status", "created_at"])


# ------------------------------ end to end ------------------------------ #
def test_all_four_sheets_land_with_entity_names_and_metadata(s3):
    results = go(s3, all_four())
    assert set(results) == {s.entity for s in SHEET_SPECS.values()}
    # the misspelt source title is loaded under the corrected entity name
    fixed = "raw/gsheets/restaurant_commission_contracts/load_date=2026-10-01/part-0000.parquet"
    assert fixed in raw_keys(s3)
    assert not any("restuarant" in k for k in raw_keys(s3))
    refunds = "raw/gsheets/support_refunds_disputes/load_date=2026-10-01/part-0000.parquet"
    row = read(s3, refunds).to_pylist()[0]
    assert row["_source_system"] == "gsheets"
    assert row["_source_object"] == "support_refunds_disputes/Sheet1"
    assert row["_load_date"] == LOAD_DATE


def test_order_of_sheet_ids_does_not_matter(s3):
    sheets = dict(reversed(list(all_four().items())))
    assert len(go(s3, sheets)) == 4


def test_rerun_is_idempotent(s3):
    go(s3, all_four(rows=3))
    go(s3, all_four(rows=3))
    assert len(raw_keys(s3)) == 4
    assert read(s3, raw_keys(s3)[0]).num_rows == 3


def test_missing_sheet_fails_the_run_but_loads_the_others(s3):
    sheets = all_four()
    del sheets["id-1"]  # marketing_campaigns_promos not configured/shared
    with pytest.raises(RuntimeError, match="marketing_campaigns_promos"):
        go(s3, sheets)
    assert len(raw_keys(s3)) == 3


def test_renamed_column_fails_that_sheet_only(s3):
    sheets = all_four()
    values = sheets["id-3"]._values
    values[0] = [h if h != "refund_amount" else "refund_eur" for h in values[0]]  # someone renamed a header
    with pytest.raises(RuntimeError, match="support_refunds_disputes"):
        go(s3, sheets)
    keys = raw_keys(s3)
    assert len(keys) == 3 and not any("support_refunds" in k for k in keys)


def test_unknown_sheet_title_fails_loudly(s3):
    sheets = all_four()
    sheets["id-9"] = FakeSpreadsheet("some_other_sheet", [["a"], ["1"]])
    with pytest.raises(RuntimeError, match="some_other_sheet"):
        go(s3, sheets)


def test_entity_filter_only_extracts_the_requested_sheet(s3):
    results = go(s3, all_four(), entities=["courier_shifts_incentives"])
    assert list(results) == ["courier_shifts_incentives"]
    assert len(raw_keys(s3)) == 1


def test_no_sheet_ids_configured_is_a_clear_error(s3):
    with pytest.raises(RuntimeError, match="GOOGLE_SHEET_IDS"):
        run(LOAD_DATE, settings=settings_for([]), s3_client=s3, client=FakeClient({}))