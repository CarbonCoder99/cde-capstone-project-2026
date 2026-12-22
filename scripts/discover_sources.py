#!/usr/bin/env python3
"""Read-only discovery of CDEBite's three source systems.

Usage:
    python scripts/discover_sources.py pg
    python scripts/discover_sources.py s3
    python scripts/discover_sources.py sheets
    python scripts/discover_sources.py all

Writes JSON reports to ./profiling_output/ (git-ignored). Nothing is ever written
to a source system. Row-level samples are NOT printed or saved: only counts,
types, ranges, and the distinct values of low-cardinality text columns.
"""
import argparse
import io
import json
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import date, timedelta
from pathlib import Path

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # dotenv is optional
    pass

OUT_DIR = Path("profiling_output")
REGION = os.getenv("AWS_REGION", "eu-central-1")
KEY_RE = re.compile(r"year=(\d{4})/month=(\d{1,2})/day=(\d{1,2})/")
EXPECTED_TABLES = {"users", "restaurants", "orders", "order_items", "payments", "couriers"}
MAX_DISTINCT_TO_LIST = 30

# Each check returns a single number. A failing check (e.g. a column name that
# differs from the README) is recorded as an error and does not stop the run.
PG_CHECKS = {
    "users.email_not_normalised": "select count(*) from {users} where email is not null and email <> lower(btrim(email))",
    "users.email_null": "select count(*) from {users} where email is null",
    "users.duplicate_emails_after_normalising": (
        "select coalesce(sum(c-1),0) from (select count(*) c from {users} "
        "where email is not null group by lower(btrim(email)) having count(*)>1) x"
    ),
    "payments.orders_with_multiple_rows": (
        "select count(*) from (select order_id from {payments} group by order_id having count(*)>1) x"
    ),
    "payments.duplicate_provider_txn_ref": (
        "select coalesce(sum(c-1),0) from (select count(*) c from {payments} "
        "where provider_txn_ref is not null group by provider_txn_ref having count(*)>1) x"
    ),
    "orders.without_any_payment": (
        "select count(*) from {orders} o where not exists (select 1 from {payments} p where p.order_id=o.order_id)"
    ),
    "orders.total_not_subtotal_plus_fee_minus_discount": (
        "select count(*) from {orders} where total_amount is not null and "
        "abs(total_amount - (subtotal_amount + delivery_fee - discount_amount)) > 0.01"
    ),
    "orders.delivered_before_placed": "select count(*) from {orders} where delivered_at < placed_at",
    "orders.null_courier": "select count(*) from {orders} where courier_id is null",
    "orders.orphan_user": "select count(*) from {orders} o where not exists (select 1 from {users} u where u.user_id=o.user_id)",
    "orders.orphan_restaurant": (
        "select count(*) from {orders} o where not exists (select 1 from {restaurants} r where r.restaurant_id=o.restaurant_id)"
    ),
    "order_items.orphan_order": (
        "select count(*) from {order_items} i where not exists (select 1 from {orders} o where o.order_id=i.order_id)"
    ),
    "orders.subtotal_not_sum_of_items": (
        "select count(*) from {orders} o join (select order_id, sum(line_total) s from {order_items} group by 1) i "
        "on i.order_id=o.order_id where abs(o.subtotal_amount - i.s) > 0.01"
    ),
}


def save(name, payload):
    OUT_DIR.mkdir(exist_ok=True)
    path = OUT_DIR / f"{name}.json"
    path.write_text(json.dumps(payload, indent=2, default=str))
    print(f"\n-> full report written to {path}")


# --------------------------------------------------------------------------- #
# Postgres (Supabase)
# --------------------------------------------------------------------------- #
def get_pg_conn():
    import boto3
    import psycopg2

    ssm = boto3.client("ssm", region_name=REGION)
    raw = ssm.get_parameter(
        Name=os.getenv("SSM_SUPABASE_PARAM", "/production/supabase/database/credentials"),
        WithDecryption=True,
    )["Parameter"]["Value"].strip()

    if raw.lower().startswith("postgres"):  # a DSN / connection string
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


def profile_pg():
    conn = get_pg_conn()
    cur = conn.cursor()
    cur.execute("select current_database(), current_user")
    db, usr = cur.fetchone()
    print(f"\n=== POSTGRES === (database={db}, user={usr})")

    # pg_tables is not privilege-filtered, unlike information_schema.tables
    cur.execute(
        "select schemaname, tablename from pg_catalog.pg_tables "
        "where schemaname not in ('pg_catalog', 'information_schema') "
        "and schemaname not like 'pg_toast%' order by 1, 2"
    )
    found = defaultdict(list)
    for s, t in cur.fetchall():
        found[s].append(t)
    print("Schemas and tables in this database:")
    for s, ts in found.items():
        print(f"  {s}: {ts}")

    def score(s):
        return sum(t.lower() in EXPECTED_TABLES for t in found.get(s, []))

    schema = os.getenv("PG_SCHEMA") or None
    if not schema or score(schema) == 0:
        if schema:
            print(f"PG_SCHEMA={schema!r} has none of the expected tables; auto-detecting.")
        schema = max(found, key=score, default=None)

    report = {"database": db, "user": usr, "schemas": dict(found), "schema_used": schema,
              "tables": {}, "checks": {}}
    if not schema or score(schema) == 0:
        print("\nNo expected tables found in any schema. Likely causes: the credentials point at "
              "a different database, or the tables use names we don't expect.")
        save("profile_postgres", report)
        return

    print(f"\nUsing schema: {schema}")
    names = {t.lower(): f'"{schema}"."{t}"' for t in found[schema] if t.lower() in EXPECTED_TABLES}

    for t in found[schema]:
        if t.lower() not in EXPECTED_TABLES:
            continue
        qt = names[t.lower()]
        try:
            cur.execute(
                "select column_name, data_type from information_schema.columns "
                "where table_schema=%s and table_name=%s order by ordinal_position",
                (schema, t),
            )
            cols = cur.fetchall()
            cur.execute(f"select count(*) from {qt}")
            info = {"rows": cur.fetchone()[0], "columns": {}}
            for name, dtype in cols:
                qc = f'"{name}"'
                cur.execute(f"select count(*) filter (where {qc} is null), count(distinct {qc}) from {qt}")
                nulls, distinct = cur.fetchone()
                col = {"type": dtype, "nulls": nulls, "distinct": distinct}
                if dtype in ("character varying", "text", "character") and 0 < distinct <= MAX_DISTINCT_TO_LIST:
                    cur.execute(f"select {qc}, count(*) from {qt} group by 1 order by 2 desc")
                    col["values"] = {repr(v): n for v, n in cur.fetchall()}
                if dtype.startswith(("timestamp", "date", "integer", "bigint", "numeric", "double", "real")):
                    cur.execute(f"select min({qc}), max({qc}) from {qt}")
                    lo, hi = cur.fetchone()
                    col["min"], col["max"] = str(lo), str(hi)
                info["columns"][name] = col
            report["tables"][t] = info
        except Exception as exc:  # noqa: BLE001
            report["tables"][t] = {"error": str(exc).splitlines()[0]}

    for name, sql in PG_CHECKS.items():
        try:
            cur.execute(sql.format(**names))
            report["checks"][name] = int(cur.fetchone()[0])
        except Exception as exc:  # noqa: BLE001 - discovery should keep going
            report["checks"][name] = f"ERROR: {str(exc).splitlines()[0]}"

    print("\nTables:")
    for t, info in report["tables"].items():
        if "error" in info:
            print(f"  {t:<14}ERROR: {info['error']}")
        else:
            print(f"  {t:<14}{info['rows']:>8} rows, {len(info['columns'])} columns")
    print("\nData-quality probes:")
    for name, val in report["checks"].items():
        print(f"  {name:<52}{val}")
    save("profile_postgres", report)

# --------------------------------------------------------------------------- #
# S3 (Parquet)
# --------------------------------------------------------------------------- #
def profile_s3():
    import boto3
    import pyarrow.parquet as pq

    bucket = os.getenv("S3_BUCKET", "cde-capstone-project")
    prefix = os.getenv("S3_PREFIX", "cdebite/")
    s3 = boto3.client("s3", region_name=REGION)

    by_entity = defaultdict(list)
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            rest = o["Key"][len(prefix):]
            if not rest or rest.endswith("/"):
                continue
            by_entity[rest.split("/")[0]].append(o)

    report = {"bucket": bucket, "prefix": prefix, "entities": {}}
    print("\n=== S3 ===")
    for entity, objs in sorted(by_entity.items()):
        dates, unmatched = set(), 0
        per_month, ext = Counter(), Counter()
        for o in objs:
            ext[Path(o["Key"]).suffix or "(none)"] += 1
            m = KEY_RE.search(o["Key"])
            if not m:
                unmatched += 1
                continue
            y, mo, d = map(int, m.groups())
            try:
                dates.add(date(y, mo, d))
                per_month[f"{y}-{mo:02d}"] += 1
            except ValueError:
                unmatched += 1

        missing = []
        if dates:
            d = min(dates)
            while d <= max(dates):
                if d not in dates:
                    missing.append(d.isoformat())
                d += timedelta(days=1)

        sizes = [o["Size"] for o in objs]
        keys = sorted(o["Key"] for o in objs)
        info = {
            "objects": len(objs),
            "total_mb": round(sum(sizes) / 1e6, 2),
            "zero_byte_objects": sum(1 for s in sizes if s == 0),
            "extensions": dict(ext),
            "objects_per_month": dict(sorted(per_month.items())),
            "first_day": min(dates).isoformat() if dates else None,
            "last_day": max(dates).isoformat() if dates else None,
            "missing_days_in_range": missing,
            "keys_not_matching_hive_pattern": unmatched,
            "example_key": keys[0],
            "sampled_files": [],
        }

        sample_keys = sorted({keys[0], keys[len(keys) // 2], keys[-1]})
        size_of = {o["Key"]: o["Size"] for o in objs}
        for k in sample_keys:
            if not k.endswith(".parquet") or size_of[k] > 300e6 or size_of[k] == 0:
                continue
            body = s3.get_object(Bucket=bucket, Key=k)["Body"].read()
            pf = pq.ParquetFile(io.BytesIO(body))
            info["sampled_files"].append(
                {
                    "key": k,
                    "rows": pf.metadata.num_rows,
                    "row_groups": pf.metadata.num_row_groups,
                    "schema": {f.name: str(f.type) for f in pf.schema_arrow},
                }
            )
        report["entities"][entity] = info

        print(f"\n{entity}: {info['objects']} objects, {info['total_mb']} MB")
        print(f"  range: {info['first_day']} -> {info['last_day']}  | months: {info['objects_per_month']}")
        print(f"  missing days in range: {len(missing)}  | zero-byte: {info['zero_byte_objects']}"
              f"  | non-hive keys: {unmatched}")
    save("profile_s3", report)


# --------------------------------------------------------------------------- #
# Google Sheets
# --------------------------------------------------------------------------- #
def header_issues(headers):
    issues = []
    seen = Counter(h.strip().lower() for h in headers)
    for h in headers:
        if h.strip() == "":
            issues.append("empty header cell")
            continue
        if h != h.strip():
            issues.append(f"leading/trailing whitespace: {h!r}")
        if re.search(r"[A-Z\s]", h.strip()):
            issues.append(f"not snake_case: {h!r}")
    issues += [f"duplicate header: {k!r}" for k, n in seen.items() if k and n > 1]
    return issues


def profile_sheets():
    import gspread

    key_path = os.environ["GOOGLE_APPLICATION_CREDENTIALS"]
    email = json.loads(Path(key_path).read_text()).get("client_email")
    gc = gspread.service_account(filename=key_path)
    report = {"spreadsheets": {}}
    print("\n=== GOOGLE SHEETS ===")
    print(f"Service account in use: {email}")
    # Preferred: open each sheet directly by ID/URL (GOOGLE_SHEET_IDS, comma-separated).
    # This gives a precise error per sheet instead of a silent empty list.
    raw_ids = [x.strip() for x in os.getenv("GOOGLE_SHEET_IDS", "").split(",") if x.strip()]
    sheets, open_errors = [], {}
    if raw_ids:
        for raw in raw_ids:
            m = re.search(r"/d/([\w-]+)", raw)
            sid = m.group(1) if m else raw
            try:
                sheets.append(gc.open_by_key(sid))
            except Exception as exc:  # noqa: BLE001
                status = getattr(getattr(exc, "response", None), "status_code", "")
                open_errors[sid] = f"{type(exc).__name__} {status}: {str(exc)[:300]}"
                print(f"\nCould not open {sid}\n  {open_errors[sid]}")
        report["open_errors"] = open_errors
    else:
        sheets = gc.openall()
        if not sheets:
            print("No spreadsheets visible via Drive listing. Set GOOGLE_SHEET_IDS in .env to open "
                  "each sheet directly and see the exact error.")
    for sh in sheets:
        entry = {}
        for ws in sh.worksheets():
            vals = ws.get_all_values()
            headers = vals[0] if vals else []
            rows = vals[1:] if vals else []
            blank_rows = sum(1 for r in rows if not any(c.strip() for c in r))
            dup_rows = len(rows) - len({tuple(r) for r in rows})
            cols = {}
            for i, h in enumerate(headers):
                col_vals = [r[i] if i < len(r) else "" for r in rows]
                distinct = set(col_vals)
                c = {"blank": sum(1 for v in col_vals if not v.strip()), "distinct": len(distinct)}
                if 0 < len(distinct) <= MAX_DISTINCT_TO_LIST:
                    c["values"] = dict(Counter(col_vals).most_common())
                cols[h] = c
            entry[ws.title] = {
                "rows": len(rows),
                "headers": headers,
                "header_issues": header_issues(headers),
                "blank_rows": blank_rows,
                "fully_duplicate_rows": dup_rows,
                "columns": cols,
            }
            print(f"\n{sh.title} / {ws.title}: {len(rows)} rows")
            print(f"  headers: {headers}")
            print(f"  header issues: {entry[ws.title]['header_issues'] or 'none'}")
            print(f"  blank rows: {blank_rows} | fully duplicate rows: {dup_rows}")
        report["spreadsheets"][sh.title] = entry
    save("profile_sheets", report)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("target", choices=["pg", "s3", "sheets", "all"])
    args = parser.parse_args()
    runners = {"pg": profile_pg, "s3": profile_s3, "sheets": profile_sheets}
    for name in runners if args.target == "all" else [args.target]:
        try:
            runners[name]()
        except Exception as exc:  # noqa: BLE001
            print(f"\n[{name}] FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)


if __name__ == "__main__":
    main()