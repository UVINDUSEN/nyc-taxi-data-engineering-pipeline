"""PostgreSQL operations: schema setup, bulk COPY, dimensional merge, audit trail."""
from __future__ import annotations

import csv
import io
from collections import Counter

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from taxi_pipeline.cleaning import STAGE_COLUMNS
from taxi_pipeline.config import DATA_DIR, DATABASE_URL, ROOT
from taxi_pipeline.logging_utils import get_logger

logger = get_logger(__name__)


def connect():
    return psycopg2.connect(DATABASE_URL, connect_timeout=10)


def initialize_schema() -> None:
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute((ROOT / "sql" / "schema.sql").read_text(encoding="utf8"))
    finally:
        conn.close()
    logger.info("schema_initialized")


def enrich_zones() -> int:
    """Enrich the zone dimension from official TLC CSV when downloaded; otherwise use Unknown."""
    lookup = DATA_DIR / "taxi_zone_lookup.csv"
    if not lookup.exists():
        logger.warning("zone_lookup_not_found; fact zone keys still work with Unknown labels")
        return 0
    with lookup.open(newline="", encoding="utf-8-sig") as f:
        rows = [
            (int(r["LocationID"]), r["Borough"], r["Zone"], r["service_zone"])
            for r in csv.DictReader(f)
            if r["LocationID"].isdigit()
        ]
    if not rows:
        return 0
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """INSERT INTO mart.dim_zone (zone_id, borough, zone_name, service_zone)
                       VALUES %s ON CONFLICT (zone_id) DO UPDATE SET
                         borough=EXCLUDED.borough, zone_name=EXCLUDED.zone_name,
                         service_zone=EXCLUDED.service_zone""",
                    rows,
                )
    finally:
        conn.close()
    logger.info("zone_lookup_loaded", extra={"rows": len(rows)})
    return len(rows)


def create_run(month: str) -> int:
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO etl.pipeline_runs (source_month) VALUES (%s) RETURNING run_id",
                    (month,),
                )
                return int(cur.fetchone()[0])
    finally:
        conn.close()


def finish_run(
    run_id: int,
    status: str,
    extracted: int,
    valid: int,
    inserted: int,
    rejects: Counter[str],
    error: str | None = None,
) -> None:
    assert status in ("SUCCEEDED", "FAILED")
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """UPDATE etl.pipeline_runs SET status=%s, finished_at=NOW(),
                       extracted_rows=%s, valid_rows=%s, rejected_rows=%s, inserted_rows=%s,
                       error_message=%s WHERE run_id=%s""",
                    (status, extracted, valid, extracted - valid, inserted, error, run_id),
                )
                if rejects:
                    execute_values(
                        cur,
                        """INSERT INTO etl.rejection_summary (run_id, reason, rejected_count)
                           VALUES %s ON CONFLICT (run_id, reason) DO UPDATE
                           SET rejected_count=EXCLUDED.rejected_count""",
                        [(run_id, reason, count) for reason, count in rejects.items()],
                    )
    finally:
        conn.close()


# Staging columns have exactly the same order as clean_batch output.
CREATE_TEMP = """
CREATE TEMP TABLE stage_clean_trips (
    source_month CHAR(7), source_row_number BIGINT, pickup_date_key INTEGER,
    pickup_hour_key SMALLINT, pickup_zone_id INTEGER, dropoff_zone_id INTEGER,
    payment_type SMALLINT, vendor_id SMALLINT, passenger_count SMALLINT,
    pickup_datetime TIMESTAMP, dropoff_datetime TIMESTAMP,
    trip_distance_miles NUMERIC(12,3), duration_minutes NUMERIC(12,3),
    fare_amount NUMERIC(12,2), total_amount NUMERIC(12,2)
) ON COMMIT DROP
"""

# We COPY rather than executing 1 SQL insert per trip. All 3 dimension merges and
# the fact merge happen in a single transaction for each batch.
MERGE_DIM_DATE = """
INSERT INTO mart.dim_date
  (date_key, calendar_date, year_num, month_num, day_num, day_of_week, is_weekend)
SELECT DISTINCT pickup_date_key, pickup_datetime::date,
    EXTRACT(YEAR FROM pickup_datetime)::smallint,
    EXTRACT(MONTH FROM pickup_datetime)::smallint,
    EXTRACT(DAY FROM pickup_datetime)::smallint,
    EXTRACT(ISODOW FROM pickup_datetime)::smallint,
    EXTRACT(ISODOW FROM pickup_datetime) IN (6,7)
FROM stage_clean_trips ON CONFLICT (date_key) DO NOTHING
"""
MERGE_DIM_ZONE = """
INSERT INTO mart.dim_zone (zone_id)
SELECT zone_id FROM (
    SELECT pickup_zone_id AS zone_id FROM stage_clean_trips
    UNION
    SELECT dropoff_zone_id AS zone_id FROM stage_clean_trips
) AS all_zones
ON CONFLICT (zone_id) DO NOTHING
"""
MERGE_FACT = """
INSERT INTO mart.fact_taxi_trips
 (source_month, source_row_number, pickup_date_key, pickup_hour_key,
  pickup_zone_id, dropoff_zone_id, payment_type, vendor_id, passenger_count,
  pickup_datetime, dropoff_datetime, trip_distance_miles, duration_minutes,
  fare_amount, total_amount)
SELECT source_month, source_row_number, pickup_date_key, pickup_hour_key,
       pickup_zone_id, dropoff_zone_id, payment_type, vendor_id, passenger_count,
       pickup_datetime, dropoff_datetime, trip_distance_miles, duration_minutes,
       fare_amount, total_amount
FROM stage_clean_trips
ON CONFLICT (source_month, source_row_number) DO NOTHING
"""


def bulk_load(cleaned: pd.DataFrame) -> int:
    """Atomic stage -> dimensions -> fact, safely rerunnable by source row identity."""
    if cleaned.empty:
        return 0
    csv_data = io.StringIO()
    cleaned[STAGE_COLUMNS].to_csv(
        csv_data, index=False, na_rep="", date_format="%Y-%m-%d %H:%M:%S.%f"
    )
    csv_data.seek(0)
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(CREATE_TEMP)
                cur.copy_expert(
                    "COPY stage_clean_trips (" + ", ".join(STAGE_COLUMNS) +
                    ") FROM STDIN WITH (FORMAT CSV, HEADER TRUE, NULL '')",
                    csv_data,
                )
                cur.execute(MERGE_DIM_DATE)
                cur.execute(MERGE_DIM_ZONE)
                cur.execute(MERGE_FACT)
                return cur.rowcount
    finally:
        conn.close()
