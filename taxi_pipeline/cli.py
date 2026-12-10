"""Command line for setup, Prefect ETL runs and analytical QA."""
from __future__ import annotations

import argparse
import json

from taxi_pipeline.config import MONTHS
from taxi_pipeline.db import connect, enrich_zones, initialize_schema
from taxi_pipeline.flow import taxi_batch_flow


def validate() -> dict:
    queries = {
        "fact_rows": "SELECT COUNT(*) FROM mart.fact_taxi_trips",
        "months_loaded": "SELECT COUNT(DISTINCT source_month) FROM mart.fact_taxi_trips",
        "dim_dates": "SELECT COUNT(*) FROM mart.dim_date",
        "dim_hours": "SELECT COUNT(*) FROM mart.dim_hour",
        "dim_zones": "SELECT COUNT(*) FROM mart.dim_zone",
        "dim_payments": "SELECT COUNT(*) FROM mart.dim_payment",
        "duplicate_source_keys": """SELECT COUNT(*) FROM (
            SELECT source_month, source_row_number FROM mart.fact_taxi_trips
            GROUP BY 1,2 HAVING COUNT(*) > 1) d""",
        "failed_runs": "SELECT COUNT(*) FROM etl.pipeline_runs WHERE status='FAILED'",
        "stream_raw": "SELECT COUNT(*) FROM stream.taxi_events_raw",
        "stream_aggregate_rows": "SELECT COUNT(*) FROM stream.taxi_window_agg",
    }
    conn = connect()
    try:
        with conn.cursor() as cur:
            results = {}
            for name, sql in queries.items():
                cur.execute(sql)
                results[name] = int(cur.fetchone()[0])
    finally:
        conn.close()
    results["checks_pass"] = (
        results["months_loaded"] >= 2 and
        results["fact_rows"] > 0 and
        results["dim_dates"] > 0 and
        results["dim_hours"] == 24 and
        results["dim_zones"] > 0 and
        results["dim_payments"] == 7 and
        results["duplicate_source_keys"] == 0
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="NYC Taxi - batch ETL assessment")
    subs = parser.add_subparsers(dest="command", required=True)
    subs.add_parser("init-db")
    subs.add_parser("validate")
    run = subs.add_parser("batch")
    run.add_argument("--months", nargs="+", default=list(MONTHS))
    run.add_argument("--sample-rows", type=int, default=None,
                     help="Only this many source rows per month (demo mode)")
    args = parser.parse_args()
    if args.command == "init-db":
        initialize_schema()
        enrich_zones()
    elif args.command == "batch":
        print(json.dumps(taxi_batch_flow(months=args.months, sample_rows=args.sample_rows),
                         indent=2))
    elif args.command == "validate":
        result = validate()
        print(json.dumps(result, indent=2))
        if not result["checks_pass"]:
            raise SystemExit("VALIDATION FAILED: confirm both months were loaded")


if __name__ == "__main__":
    main()
