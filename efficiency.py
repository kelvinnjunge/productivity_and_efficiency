
import os
import sys
import pandas as pd
import numpy as np
import time
import re
import logging
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from acl_py_util import acl_py_util, logger

load_dotenv()

RS_HOST = os.getenv("RS_HOST")
RS_DB   = os.getenv("RS_DB")
RS_USER = os.getenv("RS_USER")
RS_PW   = os.getenv("RS_PW")
RS_PORT = os.getenv("RS_PORT")

FULL_TABLE = os.getenv("FULL_TABLE", "operations.productivity_and_efficiency")

EXPECTED_COLUMNS = [
    "cluster",
    "company",
    "region",
    "branch",
    "date",
    "bags",
    "qty_produced",
    "production_damages",
    "foc",
    "deductions",
    "total_goods_issue_qty",
    "production_employee_count",
    "packing_employee_count",
    "production_efficiency",
    "production_efficiency_target",
    "production_efficiency_attainment",
    "qty_packed",
    "packing_efficiency",
    "packing_efficiency_target",
    "packing_efficiency_attainment",
    "branch_capacity",
    "actual_yield",
    "yield_target"
]

COLUMN_ALIASES = {
    "bags": "bags",
    "branch": "branch",
    "cluster": "cluster",
    "company": "company",
    "date": "date",
    "region": "region",
    "qty_produced": "qty_produced",
    "production_damages": "production_damages",
    "foc": "foc",
    "deductions": "deductions",
    "total_goods_issue_qty": "total_goods_issue_qty",
    "production_employee_count": "production_employee_count",
    "packing_employee_count": "packing_employee_count",
    "production_efficiency": "production_efficiency",
    "production_efficiency_target": "production_efficiency_target",
    "production_efficiency_attainment": "production_efficiency_attainment",
    "qty_packed": "qty_packed",
    "packing_efficiency": "packing_efficiency",
    "packing_efficiency_target": "packing_efficiency_target",
    "packing_efficiency_attainment": "packing_efficiency_attainment",
    "branch_capacity": "branch_capacity",
    "actual_yield": "actual_yield",
    "yield_target": "yield_target"
}

def clean_dataframe(df):
    df.columns = (
        df.columns
        .str.strip()
        .str.lower()
        .str.replace(" ", "_")
    )

    df = df.rename(columns=COLUMN_ALIASES)

    text_cols = df.select_dtypes(include=["object"]).columns
    for col in text_cols:
        df[col] = df[col].astype(str).str.strip()

    return df.replace({np.nan: None})


def enforce_data_types(df):
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date

    numeric_cols = [
        "bags",
        "qty_produced",
        "production_damages",
        "foc",
        "deductions",
        "total_goods_issue_qty",
        "production_employee_count",
        "packing_employee_count",
        "qty_packed",
        "production_efficiency",
        "production_efficiency_target",
        "production_efficiency_attainment",
        "packing_efficiency",
        "packing_efficiency_target",
        "packing_efficiency_attainment",
        "branch_capacity",
        "actual_yield",
        "yield_target"
    ]

    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    return df


def enforce_schema(df):
    for col in EXPECTED_COLUMNS:
        if col not in df.columns:
            logger.warning("Missing column: %s → NULL filled", col)
            df[col] = None

    return df[EXPECTED_COLUMNS]

def main():
    start = time.time()
    logger.info("ETL STARTED")

    # ── Extract
    try:
        df = acl_py_util.from_an()
    except Exception:
        logger.exception("ACL failed")
        return

    if df is None or df.empty:
        logger.error("No data found")
        return

    # ── Transform
    df = clean_dataframe(df)
    df = enforce_data_types(df)
    df = enforce_schema(df)

    logger.info("Rows ready: %s", len(df))

    rows = [tuple(r) for r in df.to_numpy()]
    cols_sql = ",".join([f'"{c}"' for c in df.columns])
    insert_sql = f"INSERT INTO {FULL_TABLE} ({cols_sql}) VALUES %s"

    # Load
    conn = psycopg2.connect(
        host=RS_HOST,
        dbname=RS_DB,
        user=RS_USER,
        password=RS_PW,
        port=RS_PORT
    )

    try:
        conn.autocommit = False

        with conn.cursor() as cur:

            schema = FULL_TABLE.split(".")[0]

            # safe schema + table creation
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")

            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {FULL_TABLE} (
                    date DATE,
                    cluster VARCHAR(50),
                    company VARCHAR(100),
                    region VARCHAR(50),
                    branch VARCHAR(50),
                    bags DECIMAL(10,4),
                    qty_produced DECIMAL(10,4),
                    production_damages DECIMAL(10,4),
                    foc DECIMAL(10,4),
                    deductions DECIMAL(10,4),
                    total_goods_issue_qty DECIMAL(10,4),
                    production_employee_count DECIMAL(10,4),
                    packing_employee_count DECIMAL(10,4),
                    production_efficiency DECIMAL(10,4),
                    production_efficiency_target DECIMAL(10,4),
                    production_efficiency_attainment DECIMAL(10,4),
                    qty_packed DECIMAL(10,4),
                    packing_efficiency DECIMAL(10,4),
                    packing_efficiency_target DECIMAL(10,4),
                    packing_efficiency_attainment DECIMAL(10,4),
                    branch_capacity DECIMAL(10,4),
                    actual_yield FLOAT8,
                    yield_target FLOAT8
                );
            """)

            # full refresh strategy
            cur.execute(f"TRUNCATE TABLE {FULL_TABLE};")

            execute_values(cur, insert_sql, rows, page_size=2000)

        conn.commit()
        logger.info("LOAD SUCCESSFUL")

    except Exception:
        conn.rollback()
        logger.exception("LOAD FAILED")
        raise

    finally:
        conn.close()

    logger.info("DONE in %.2fs", time.time() - start)


if __name__ == "__main__":
    main()