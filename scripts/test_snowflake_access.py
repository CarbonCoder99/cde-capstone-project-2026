#!/usr/bin/env python3
"""End-to-end check of the Snowflake identity + grants built by Terraform.

Logs in as the Airflow service user (key-pair auth) and proves least privilege:
  - CDEBITE_LOADER can create a table in RAW and insert into it
  - CDEBITE_TRANSFORMER can read that table (future grant) and build a view in STAGING
  - CDEBITE_LOADER can NOT create anything in MARTS

Needs in .env (or the environment):
    SNOWFLAKE_ACCOUNT=<org>-<account>
    SNOWFLAKE_USER=SVC_AIRFLOW
    SNOWFLAKE_PRIVATE_KEY_PATH=~/.snowflake/airflow_key.p8

Install:  pip install snowflake-connector-python python-dotenv
Creates and drops only objects named _SMOKE_*.
"""
import os
import sys
from pathlib import Path

import snowflake.connector
from cryptography.hazmat.primitives import serialization
from snowflake.connector.errors import ProgrammingError

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


def private_key_der(path):
    key = serialization.load_pem_private_key(Path(path).expanduser().read_bytes(), password=None)
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def run(conn, sql):
    cur = conn.cursor()
    try:
        cur.execute(sql)
        return cur.fetchall()
    finally:
        cur.close()


def check(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


def main():
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key=private_key_der(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]),
        warehouse="CDEBITE_WH",
        database="CDEBITE",
    )
    results = []
    try:
        who = run(conn, "select current_user(), current_role()")[0]
        print(f"Connected as {who[0]} (default role {who[1]})")

        print("\nAs CDEBITE_LOADER:")
        run(conn, "use role CDEBITE_LOADER")
        run(conn, "create or replace table RAW._SMOKE_TEST (id int)")
        run(conn, "insert into RAW._SMOKE_TEST values (1)")
        results.append(check("created a table in RAW and inserted a row", True))
        try:
            run(conn, "create table MARTS._SMOKE_NOPE (id int)")
            run(conn, "drop table MARTS._SMOKE_NOPE")
            results.append(check("blocked from creating in MARTS", False))
        except ProgrammingError:
            results.append(check("blocked from creating in MARTS (expected denial)", True))

        print("\nAs CDEBITE_TRANSFORMER:")
        run(conn, "use role CDEBITE_TRANSFORMER")
        n = run(conn, "select count(*) from RAW._SMOKE_TEST")[0][0]
        results.append(check("read the loader's table via the future grant", n == 1))
        run(conn, "create or replace view STAGING._SMOKE_VIEW as select * from RAW._SMOKE_TEST")
        n = run(conn, "select count(*) from STAGING._SMOKE_VIEW")[0][0]
        results.append(check("built and queried a view in STAGING", n == 1))
    except Exception as exc:  # noqa: BLE001
        print(f"\nERROR: {type(exc).__name__}: {exc}")
        results.append(False)
    finally:
        # Cleanup: each object is dropped by the role that owns it.
        for role, sql in [
            ("CDEBITE_TRANSFORMER", "drop view if exists STAGING._SMOKE_VIEW"),
            ("CDEBITE_LOADER", "drop table if exists RAW._SMOKE_TEST"),
        ]:
            try:
                run(conn, f"use role {role}")
                run(conn, sql)
            except Exception as exc:  # noqa: BLE001
                print(f"cleanup warning ({sql}): {exc}")
        conn.close()

    print("\nALL CHECKS PASSED" if results and all(results) else "\nSOME CHECKS FAILED")
    sys.exit(0 if results and all(results) else 1)


if __name__ == "__main__":
    main()