"""Extract the four operational/commercial Google Sheets to the raw zone.

The sheets are static, so every run lands a full snapshot for the logical date:
    raw/gsheets/<entity>/load_date=YYYY-MM-DD/part-0000.parquet

Raw-layer rules for sheets:
  - every column is stored as a STRING exactly as displayed (typing/parsing happens in dbt)
  - header names are made safe (lower-case, snake_case, de-duplicated); values are untouched
  - blank cells become NULL (a sheet cannot tell "empty" from "missing"); fully blank rows are dropped
  - schema contract: if an expected column is missing the run FAILS loudly instead of loading
    a silently broken table; unexpected extra columns are kept with a warning

Sheets are matched to entities by their spreadsheet TITLE, so the order of GOOGLE_SHEET_IDS
does not matter. The source title `restuarant_commission_contracts` is misspelt; we accept it
and load it as `restaurant_commission_contracts`.

Manual run:
    python -m cde_capstone_project.extractors.gsheets --date 2026-10-01
"""
import argparse
import json
import os
import re
import sys
import time
from collections import Counter
from dataclasses import dataclass
from datetime import date

import boto3
import pyarrow as pa

from cde_capstone_project.config import Settings, get_settings
from cde_capstone_project.logging_setup import get_logger
from cde_capstone_project.raw_writer import WriteResult, new_batch_id, write_raw

log = get_logger(__name__)

SOURCE = "gsheets"


class SheetSchemaError(Exception):
    """The sheet no longer has the columns the pipeline depends on."""


@dataclass(frozen=True)
class SheetSpec:
    entity: str
    expected_columns: tuple[str, ...]


SHEET_SPECS = {
    "courier_shifts_incentives": SheetSpec(
        "courier_shifts_incentives",
        ("shift_id", "courier_id", "city", "vehicle_type", "shift_start_ts", "shift_end_ts",
         "base_hourly_rate", "peak_bonus_per_order"),
    ),
    "marketing_campaigns_promos": SheetSpec(
        "marketing_campaigns_promos",
        ("campaign_promo_id", "campaign_name", "promo_code", "discount_type", "discount_value",
         "min_order_subtotal", "start_date", "end_date", "target_city"),
    ),
    "restaurant_commission_contracts": SheetSpec(
        "restaurant_commission_contracts",
        ("contract_id", "restaurant_id", "restaurant_name", "commission_pct", "onboarding_fee",
         "effective_from", "effective_to"),
    ),
    "support_refunds_disputes": SheetSpec(
        "support_refunds_disputes",
        ("ticket_id", "order_id", "reason", "refund_amount", "status", "created_at"),
    ),
}
# spreadsheet title -> entity (includes the misspelt real title)
TITLE_TO_ENTITY = {
    "courier_shifts_incentives": "courier_shifts_incentives",
    "marketing_campaigns_promos": "marketing_campaigns_promos",
    "restuarant_commission_contracts": "restaurant_commission_contracts",
    "restaurant_commission_contracts": "restaurant_commission_contracts",
    "support_refunds_disputes": "support_refunds_disputes",
}


# --------------------------------------------------------------------------- #
# Pure helpers (easy to test)
# --------------------------------------------------------------------------- #
def normalize_headers(headers: list[str]) -> list[str]:
    """lower-case, snake_case, unique. `Shift ID ` -> `shift_id`; duplicates get _2, _3."""
    seen, out = Counter(), []
    for position, raw in enumerate(headers, start=1):
        name = re.sub(r"[^0-9a-z]+", "_", raw.strip().lower()).strip("_") or f"col_{position}"
        if name[0].isdigit():
            name = f"c_{name}"
        seen[name] += 1
        out.append(name if seen[name] == 1 else f"{name}_{seen[name]}")
    return out


def sheet_to_table(values: list[list[str]]) -> tuple[pa.Table, dict]:
    """Turn get_all_values() output into an all-string Arrow table."""
    if not values:
        raise SheetSchemaError("sheet is completely empty (no header row)")
    headers = normalize_headers(values[0])
    width = len(headers)
    rows, blank_rows, ragged_rows = [], 0, 0
    for raw_row in values[1:]:
        if not any(cell.strip() for cell in raw_row):
            blank_rows += 1
            continue
        if len(raw_row) != width:
            ragged_rows += 1
        padded = (list(raw_row) + [""] * width)[:width]
        rows.append([cell if cell.strip() else None for cell in padded])
    columns = {name: pa.array([r[i] for r in rows], type=pa.string()) for i, name in enumerate(headers)}
    return pa.table(columns), {"blank_rows": blank_rows, "ragged_rows": ragged_rows}


def check_columns(spec: SheetSpec, columns: list[str]) -> list[str]:
    """Raise if expected columns are missing; return any unexpected extra columns."""
    missing = [c for c in spec.expected_columns if c not in columns]
    if missing:
        raise SheetSchemaError(f"{spec.entity}: expected columns missing from the sheet: {missing}")
    return [c for c in columns if c not in spec.expected_columns]


# --------------------------------------------------------------------------- #
# Google access and extraction
# --------------------------------------------------------------------------- #
def get_client():
    """Service-account client. Key as JSON text (Docker/Airflow) or as a file path (local)."""
    import gspread

    raw_json = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON")
    if raw_json:
        return gspread.service_account_from_dict(json.loads(raw_json))
    path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if not path:
        raise RuntimeError("Set GOOGLE_SERVICE_ACCOUNT_JSON or GOOGLE_APPLICATION_CREDENTIALS")
    return gspread.service_account(filename=os.path.expanduser(path))


def extract_sheet(
    spreadsheet,
    *,
    load_date: date,
    raw_bucket: str,
    batch_id: str,
    s3_client,
    region: str | None = None,
) -> WriteResult:
    """Read the first worksheet of one spreadsheet and write it to the raw zone."""
    started = time.monotonic()
    title = spreadsheet.title
    if title not in TITLE_TO_ENTITY:
        raise ValueError(f"Unrecognised spreadsheet title {title!r}; expected {sorted(TITLE_TO_ENTITY)}")
    spec = SHEET_SPECS[TITLE_TO_ENTITY[title]]

    worksheets = spreadsheet.worksheets()
    if len(worksheets) > 1:
        log.warning("gsheets.%s: %s worksheets found, reading only the first (%s)",
                    spec.entity, len(worksheets), worksheets[0].title)
    worksheet = worksheets[0]

    table, stats = sheet_to_table(worksheet.get_all_values())
    extras = check_columns(spec, table.column_names)
    if extras:
        log.warning("gsheets.%s: unexpected extra columns kept as-is: %s", spec.entity, extras)
    if stats["blank_rows"] or stats["ragged_rows"]:
        log.warning("gsheets.%s: dropped %s blank rows; %s rows had a different cell count than header",
                    spec.entity, stats["blank_rows"], stats["ragged_rows"])
    if table.num_rows == 0:
        log.warning("gsheets.%s: header but NO data rows; the raw partition will be empty", spec.entity)

    result = write_raw(
        table,
        bucket=raw_bucket,
        source=SOURCE,
        entity=spec.entity,
        load_date=load_date,
        source_object=f"{title}/{worksheet.title}",
        batch_id=batch_id,
        s3_client=s3_client,
        region=region,
    )
    log.info("gsheets.%s: done rows=%s seconds=%.1f", spec.entity, result.rows, time.monotonic() - started)
    return result


def run(
    logical_date: date,
    *,
    entities: list[str] | None = None,
    settings: Settings | None = None,
    s3_client=None,
    client=None,
) -> dict[str, WriteResult]:
    """Snapshot every configured sheet. Raises at the end if any sheet failed or is missing."""
    settings = settings or get_settings()
    if not settings.google_sheet_ids:
        raise RuntimeError("GOOGLE_SHEET_IDS is empty; set it to the IDs of your four sheet copies")
    client = client or get_client()
    s3 = s3_client or boto3.client("s3", region_name=settings.aws_region)
    batch_id = new_batch_id()
    wanted = set(entities) if entities else {s.entity for s in SHEET_SPECS.values()}
    results, failed, seen = {}, [], set()

    for sheet_id in settings.google_sheet_ids:
        title = "?"
        try:
            spreadsheet = client.open_by_key(sheet_id)
            title = spreadsheet.title
            entity = TITLE_TO_ENTITY.get(title)
            if entity is not None and entity not in wanted:
                continue
            result = extract_sheet(
                spreadsheet,
                load_date=logical_date,
                raw_bucket=settings.raw_bucket,
                batch_id=batch_id,
                s3_client=s3,
                region=settings.aws_region,
            )
            results[entity] = result
            seen.add(entity)
        except Exception:
            log.exception("gsheets: extract FAILED for spreadsheet %r", title)
            failed.append(title)

    missing = sorted(wanted - seen - {TITLE_TO_ENTITY.get(t) for t in failed})
    if missing:
        log.error("gsheets: no spreadsheet found for: %s (check GOOGLE_SHEET_IDS and sharing)", missing)
    if failed or missing:
        raise RuntimeError(f"Sheets extract incomplete. failed={failed} missing={missing}")
    return results


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Snapshot the Google Sheets to the S3 raw zone.")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="logical date, YYYY-MM-DD")
    parser.add_argument("--entities", default="", help="comma-separated (default: all four)")
    args = parser.parse_args(argv)

    names = [e.strip() for e in args.entities.split(",") if e.strip()]
    unknown = [n for n in names if n not in SHEET_SPECS]
    if unknown:
        parser.error(f"unknown entities: {unknown}; choose from {sorted(SHEET_SPECS)}")
    try:
        run(args.date, entities=names or None)
    except Exception:
        log.exception("gsheets extract run failed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())