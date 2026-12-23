# CDEBite Unified Data Platform

Multi-source ingestion and dimensional analytics for **CDEBite**, a Lisbon-based food-delivery platform
(Lisbon, Porto, Braga, Coimbra). The platform brings three disconnected systems into one governed
warehouse so finance, operations and marketing can answer questions that were previously impossible.

## 1. Business problem

| Blind spot | What we built to answer it |
|---|---|
| Unclear order profitability | `fct_orders.contribution_margin`: commission (contract in force on the order date) + delivery fee - promo discount - courier cost - approved refunds |
| Unexplained delivery delays | Stage timings per order and a primary `delay_driver` (shift coverage gap, restaurant prep, courier transit, peak congestion) |
| Unverified marketing and funnel performance | `mart_promo_performance` (repeat vs one-time users, discount cost) and `mart_funnel_daily` |
| Data reliability friction | De-duplication, strict parsing, 179 dbt tests, cross-source reconciliation tests |

## 2. Architecture

```mermaid
flowchart LR
    subgraph Sources
        PG[(Supabase Postgres<br/>6 tables)]
        S3SRC[(S3 Parquet<br/>app events, GPS pings)]
        GS[Google Sheets x4<br/>shifts, promos, contracts, refunds]
    end

    subgraph Airflow["Airflow (Docker) - cdebite_daily DAG"]
        EX[Extract<br/>Python]
        LD[Load<br/>PUT + COPY INTO]
        DBT[dbt run + test]
    end

    RAW[(S3 raw zone<br/>Parquet + load metadata)]

    subgraph Snowflake
        R[RAW] --> ST[STAGING] --> IN[INTERMEDIATE] --> M[MARTS<br/>star schema + business marts]
    end

    PG --> EX
    S3SRC --> EX
    GS --> EX
    EX --> RAW --> LD --> R
    DBT -. transforms .-> ST
    M --> BI[Analysts / BI / ML]

    TF[Terraform<br/>S3, IAM, Snowflake] -. provisions .-> RAW
    TF -. provisions .-> Snowflake
    CI[GitHub Actions<br/>lint, test, build] -. pushes image .-> DH[(Docker Hub)]
```

**Layers.** *Raw* is untouched data plus lineage columns (`_batch_id`, `_loaded_at`, `_source_system`,
`_source_object`, `_load_date`). *Staging* cleans and de-duplicates. *Intermediate* applies business rules
(commission by date, courier cost, payment collapse). *Marts* hold dimensions, facts and business marts.

## 3. Technology choices

| Need | Choice | Why |
|---|---|---|
| Orchestration | Apache Airflow 3 | Required; retries, backfill, alerting, scheduling |
| Data lake | S3 (Parquet) | Required; cheap, columnar, already in AWS |
| Warehouse | Snowflake | Strong dbt support, separation of storage/compute, key-pair auth |
| Transformation | dbt (Snowflake adapter) | Tested, documented, version-controlled SQL |
| Infrastructure | Terraform with S3 remote state | Reproducible; state versioned, encrypted, locked |
| Packaging / CI-CD | Docker, GitHub Actions, Docker Hub | Same image everywhere; lint and test gate every change |

## 4. Repository layout

```
.
├── dags/cdebite_pipeline.py        Airflow DAG
├── src/cde_capstone_project/    Python package
│   ├── extractors/              postgres.py, s3_events.py, gsheets.py
│   ├── loaders/snowflake_raw.py S3 raw zone -> Snowflake RAW
│   ├── raw_writer.py            idempotent Parquet writer with metadata
│   ├── alerts.py, config.py, logging_setup.py
├── cdebite_dbt/                 models (staging, intermediate, marts), macros, tests
├── terraform/
│   ├── bootstrap/               remote-state bucket
│   ├── *.tf                     raw bucket (+ IAM, see Limitations)
│   └── snowflake/               warehouse, database, schemas, roles, grants, service user
├── tests/                       pytest (63 tests)
├── scripts/                     one-off profiling and access checks
├── docs/insights.sql            queries behind the business insights
├── Dockerfile, docker-compose.yaml, .github/workflows/ci-cd.yml
```

## 5. Data model (MARTS)

*Dimensions:* `dim_date`, `dim_user` (no PII), `dim_restaurant`, `dim_courier`, `dim_promo`.
*Facts:* `fct_orders` (one row per order), `fct_order_items`, `fct_payments` (attempts),
`fct_courier_shifts`, `fct_sessions`.
*Business marts:* `mart_order_profitability_daily`, `mart_delivery_performance_daily`,
`mart_promo_performance`, `mart_funnel_daily`, `mart_restaurant_performance`, `mart_courier_performance`.

## 6. Engineering practices

- **Idempotency:** every task owns one partition and replaces it; reruns never duplicate (S3 partitions
  are overwritten then pruned; Snowflake loads delete-then-copy in one transaction with a row-count check).
- **Incremental processing:** Postgres by `updated_at` window (first run is a full initial load), S3 by day
  partition with a 2-day lookback for late files, snapshots for reference data.
- **Retries and alerts:** 2 retries with exponential back-off; failures post to `ALERT_WEBHOOK_URL`.
- **Logging:** one stdout logger, captured in Airflow task logs; no credentials or personal data logged.
- **Data quality:** 179 dbt tests including business rules (totals reconcile, one contract per order,
  one settled payment per non-cancelled order, mart totals equal the fact table).
- **Security:** secrets only in `.env`/mounted files, never in git or the image; key-pair auth for Snowflake;
  PII (name, email, phone) stays in staging and is hashed or dropped in the marts.
- **Testing:** SQL logic was checked against an independent Python implementation of the business rules
  and by deliberately breaking the models to confirm the tests fail.

## 7. Setup

**Prerequisites:** Python 3.11+, Terraform >= 1.10, Docker, AWS CLI (region `eu-central-1`), a Snowflake
account (AWS Frankfurt), a Google Cloud service account with Sheets and Drive APIs enabled.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt && pip install -e .
cp .env.example .env            # fill in values; never commit .env
```

1. **Terraform (AWS):** `cd terraform/bootstrap && terraform init && terraform apply`, then in `terraform/`:
   copy `backend.hcl.example` to `backend.hcl`, `terraform init -backend-config=backend.hcl`, `terraform apply`.
2. **Snowflake:** generate two RSA key pairs (Terraform and Airflow), create the `TERRAFORM_SVC` user and role
   once in Snowsight, then `cd terraform/snowflake && terraform init -backend-config=backend.hcl && terraform apply`.
   Verify with `python scripts/test_snowflake_access.py`.
3. **Google Sheets:** copy the four sheets into your Drive as native Google Sheets, share them with the
   service account, put their IDs in `GOOGLE_SHEET_IDS`.
4. **Run the pipeline** either with Airflow or by hand:
   ```bash
   docker compose up --build            # http://localhost:8071, unpause cdebite_daily
   # or manually, for one day:
   python -m cde_capstone_project.extractors.postgres --date 2026-10-01 --initial
   python -m cde_capstone_project.loaders.snowflake_raw --date 2026-10-01 --sources postgres
   cd cdebite_dbt && set -a && source ../.env && set +a && dbt run && dbt test
   ```
5. **Quality gates:** `ruff check . && pytest`. CI runs the same plus `dbt parse` and `terraform fmt -check`;
   pushes to `main` build and push the Docker image (set `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` secrets).

## 8. Business assumptions (tunable in `dbt/dbt_project.yml`)

Revenue is recognised on delivery. The platform funds promo discounts. Commission is charged on the food
subtotal using the contract in force on the local (Lisbon) order date. Courier cost is minutes from pickup to
delivery times the hourly rate of the shift worked, plus a peak bonus. Peak hours are derived from order
volume. Sheet timestamps are treated as UTC. A delivery is "late" above `late_threshold_minutes`.

## 9. Findings about the data

- Event funnel shows almost no drop-off (events exist only for sessions that ended in an order), so
  leakage is measured after checkout: failed payments, cancellations and in-flight orders.
- `payments` holds attempts, not orders (retries), so revenue is taken from the succeeded attempt only.
- Promo codes mix upper and lower case (35% lowercase); commission contracts change mid-month.
- No late-arriving partitions exist in this static dataset; the lookback is a production safeguard.

## 10. Limitations and decisions

- **IAM:** the project account could not create IAM users or roles, so the pipeline runs with the
  developer's credentials and Snowflake loads through an internal stage instead of an S3 storage
  integration. With IAM rights, add a least-privilege pipeline role and a storage integration.
- **Snowflake stage/file format** are created by the loader at run time (provider resources were preview).
- The Docker image and the DAG's first live run are the least-exercised parts; see `docs/` for results.

## 11. Business insights and recommendations

Figures come from the production run (12,402 delivered orders of 15,500, 1-31 October 2026, plus orders that
finished on 1 November). Queries are in `docs/insights.sql`.

**Profitability.** Delivered orders generated EUR 924,892 of food sales and a contribution margin of
EUR 125,957 (13.6% of food sales, EUR 10.16 per order): commission 184,761 + delivery fees 43,267 - promo
discounts 20,863 - courier cost 72,201 - approved refunds 9,006. Across the 28 city-cuisine segments the
margin per order ranges from EUR 4.69 (Coimbra Indian) to EUR 14.67; Indian and Thai are the weakest cuisines in
almost every city, and Lisbon Pizza is the largest segment (1,158 orders) at a below-median EUR 8.94.

**Courier cost is the biggest lever.** The margin above prices courier time at the minutes spent on the road.
Couriers are paid EUR 291,888 for their shifts, so only about a quarter (EUR 72,201) of what is paid corresponds
to time spent delivering. If shifts are paid in full, the fully loaded margin is about minus EUR 94k. Every 10%
of idle courier pay removed adds about EUR 22k of margin.

**Promotions.** Promo orders earn about EUR 5.2-6.1 of margin against EUR 11.87 without a promo, at a discount
cost of EUR 20.9k. Repeat-customer rates are identical (99-100% for every code including no promo), so the data
shows no retention benefit that would pay for the discount. The campaign sheet does not describe what customers
actually receive: WEEKEND5, LUNCH10 and WELCOME15 match their rule on only 27-28% of orders, VIP25 and SAVE20 on
almost none, and code names disagree with their configured values (for example SAVE20 is set to 15%).

**Funnel and leakage.** Every session in the event data ends in an order (15,500 of 15,500), so pre-order
drop-off cannot be measured. Leakage appears after checkout: 18.0% of orders (2,786) hit a failed payment
attempt, 7.1% (1,098) were cancelled and 12.9% (2,000) were still in flight at the end of the data.

**Deliveries.** Average order-to-delivery time is 47.8 minutes. Restaurants overrun their usual preparation time by
about one minute at most, so they are not the main source of delay.

**Caveats we found and are reporting rather than hiding.**
- Only 19% of delivered orders fall inside a recorded courier shift, so the "no shift coverage" label (7,171 late
  orders) dominates the delay split and courier utilisation looks like 4.7%. Either the sheet's timestamps are in
  another timezone or couriers deliver outside their recorded shifts. Query 9 in `docs/insights.sql` tests the
  timezone explanation. Treat the delay-driver split as provisional.
- No peak hour was detected: order volume is flat across the day, so no peak bonus was priced.
- The 40-minute lateness limit flags 72% of deliveries and should be calibrated against a service-level target.
- 220 of 662 refund tickets (33%) reference orders that do not exist in Postgres; they are reported by a warning
  test and cannot affect any order's margin.

**Recommendations.**
1. Right-size courier shifts to demand and pay closer to delivery time.
2. Re-price or retire the promotions, or prove a retention effect with a controlled test.
3. Reconcile the campaign sheet with the discounts actually applied.
4. Reduce payment failures, and log abandoned sessions so the real funnel can be measured.
5. Move shifts, contracts and refunds from spreadsheets into governed tables with owners and validation.