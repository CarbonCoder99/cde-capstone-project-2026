#!/usr/bin/env python3
"""Profile the CONTENT of the source S3 Parquet files (read-only).

Answers the questions that decide how dbt staging must clean the data:
  - duplicate event/ping ids (retries)? within one day's file, or across days?
  - late arrivals: does the partition day match the event's own date? how big is the lag?
  - null rates, low-cardinality values (casing noise), numeric ranges
  - app_events.event_properties: valid JSON? which keys per event type?
  - GPS: coordinates outside Portugal, impossible speeds

Usage:  python scripts/profile_s3_content.py
Writes profiling_output/profile_s3_content.json. No row-level samples are printed or saved.
"""
import io
import json
import os
import statistics
from collections import Counter, defaultdict
from datetime import UTC, date, timedelta
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

ENTITIES = {
    # entity: (id column, event time column, arrival time column)
    "app_events": ("event_id", "event_timestamp", "ingested_at"),
    "driver_gps_pings": ("ping_id", "ping_timestamp", "received_at"),
}
PORTUGAL_BBOX = (36.9, 42.2, -9.6, -6.1)  # lat_min, lat_max, lon_min, lon_max (mainland)
MAX_DISTINCT = 30


def load_partitions(s3, bucket, base_prefix, entity, first=date(2026, 9, 25), last=date(2026, 11, 5)):
    """Yield (day, Arrow table) for each source day that has data."""
    day = first
    while day <= last:
        prefix = f"{base_prefix}{entity}/year={day.year:04d}/month={day.month:02d}/day={day.day:02d}/"
        tables = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            for o in page.get("Contents", []):
                if o["Key"].endswith(".parquet") and o["Size"] > 0:
                    body = s3.get_object(Bucket=bucket, Key=o["Key"])["Body"].read()
                    tables.append(pq.read_table(io.BytesIO(body)))
        if tables:
            yield day, (tables[0] if len(tables) == 1 else pa.concat_tables(tables, promote_options="default"))
        day += timedelta(days=1)


def pct(values, q):
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * q))] if values else None


def profile_entity(entity, parts):
    id_col, ts_col, arrival_col = ENTITIES[entity]
    rows_total = 0
    nulls, distinct = Counter(), defaultdict(Counter)
    num_range = {}
    ids_days = defaultdict(list)  # id -> list of partition days it appears in
    day_offsets, lags, parse_ok, parse_bad = Counter(), [], 0, 0
    props_keys = defaultdict(Counter)
    events_per_name = Counter()
    gps = Counter()
    files = 0

    for day, table in parts:
        files += 1
        for row in table.to_pylist():
            rows_total += 1
            ids_days[row[id_col]].append(day)
            for col, val in row.items():
                if val is None:
                    nulls[col] += 1
                elif isinstance(val, str) and col != id_col and len(distinct[col]) <= MAX_DISTINCT:
                    distinct[col][val] += 1
                elif isinstance(val, (int, float)) and not isinstance(val, bool):
                    lo, hi = num_range.get(col, (val, val))
                    num_range[col] = (min(lo, val), max(hi, val))
            ts, arrived = row.get(ts_col), row.get(arrival_col)
            if ts is not None:
                day_offsets[(ts.astimezone(UTC).date() - day).days] += 1
                if arrived is not None:
                    lags.append((arrived - ts).total_seconds())
            if entity == "app_events":
                events_per_name[row["event_name"]] += 1
                try:
                    props = json.loads(row["event_properties"]) if row["event_properties"] else {}
                    parse_ok += 1
                    for k in props if isinstance(props, dict) else []:
                        props_keys[row["event_name"]][k] += 1
                except (ValueError, TypeError):
                    parse_bad += 1
            else:
                lat, lon = row.get("latitude"), row.get("longitude")
                if lat is not None and lon is not None:
                    la0, la1, lo0, lo1 = PORTUGAL_BBOX
                    if not (la0 <= lat <= la1 and lo0 <= lon <= lo1):
                        gps["outside_portugal"] += 1
                if (row.get("speed_kmh") or 0) < 0:
                    gps["negative_speed"] += 1
                if (row.get("speed_kmh") or 0) > 100:
                    gps["speed_over_100kmh"] += 1

    dup_ids = {i: d for i, d in ids_days.items() if len(d) > 1}
    out = {
        "files": files,
        "rows": rows_total,
        "distinct_ids": len(ids_days),
        "duplicates": {
            "ids_appearing_more_than_once": len(dup_ids),
            "extra_rows_from_duplicates": sum(len(d) - 1 for d in dup_ids.values()),
            "duplicate_ids_spanning_different_days": sum(1 for d in dup_ids.values() if len(set(d)) > 1),
        },
        "event_date_minus_partition_day": dict(sorted(day_offsets.items())),
        "arrival_lag_seconds": {
            "min": min(lags) if lags else None,
            "median": statistics.median(lags) if lags else None,
            "p95": pct(lags, 0.95),
            "max": max(lags) if lags else None,
            "negative_lag_rows": sum(1 for x in lags if x < 0),
        },
        "null_counts": dict(nulls),
        "numeric_ranges": {k: list(v) for k, v in num_range.items()},
        "low_cardinality_values": {c: dict(v.most_common()) for c, v in distinct.items() if len(v) <= MAX_DISTINCT},
    }
    if entity == "app_events":
        out["event_properties"] = {
            "valid_json": parse_ok,
            "invalid_json": parse_bad,
            "keys_by_event_name": {
                name: {"rows": events_per_name[name], "keys": dict(keys.most_common())}
                for name, keys in props_keys.items()
            },
        }
    else:
        out["gps_quality"] = dict(gps)
    return out


def profile_all(s3, bucket, base_prefix):
    return {e: profile_entity(e, list(load_partitions(s3, bucket, base_prefix, e))) for e in ENTITIES}


def summarize(report):
    for entity, r in report.items():
        d, lag = r["duplicates"], r["arrival_lag_seconds"]
        print(f"\n{entity}: {r['rows']} rows in {r['files']} files, {r['distinct_ids']} distinct ids")
        print(f"  duplicates: {d['ids_appearing_more_than_once']} ids repeated "
              f"({d['extra_rows_from_duplicates']} extra rows), {d['duplicate_ids_spanning_different_days']} span different days")
        print(f"  event date minus partition day (days -> rows): {r['event_date_minus_partition_day']}")
        print(f"  arrival lag seconds: median={lag['median']} p95={lag['p95']} max={lag['max']} negative={lag['negative_lag_rows']}")
        if "event_properties" in r:
            print(f"  event_properties: {r['event_properties']['valid_json']} valid, {r['event_properties']['invalid_json']} invalid JSON")
        else:
            print(f"  GPS quality flags: {r['gps_quality']}")


def main():
    s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION") or "eu-central-1")
    bucket = os.getenv("S3_BUCKET") or "cde-capstone-project"
    prefix = os.getenv("S3_PREFIX") or "cdebite/"
    report = profile_all(s3, bucket, prefix)
    summarize(report)
    Path("profiling_output").mkdir(exist_ok=True)
    Path("profiling_output/profile_s3_content.json").write_text(json.dumps(report, indent=2, default=str))
    print("\n-> full report written to profiling_output/profile_s3_content.json")


if __name__ == "__main__":
    main()