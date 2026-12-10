"""OFFLINE fallback only; generate the SAME TWO month file names / TLC column schema.

Use real source records for the final submission whenever a network connection is available.
"""
from __future__ import annotations

import argparse
import random
from datetime import datetime, timedelta

import pandas as pd

from taxi_pipeline.config import DATA_DIR
from taxi_pipeline.source import parquet_path


def generate(rows_per_month: int = 2000, seed: int = 42) -> None:
    rng = random.Random(seed)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    for month in ("2023-01", "2023-02"):
        start = datetime.strptime(month, "%Y-%m")
        days_in_month = 31 if month.endswith("01") else 28
        rows = []
        for i in range(rows_per_month):
            pickup = start + timedelta(
                days=rng.randrange(days_in_month), hours=rng.randrange(24),
                minutes=rng.randrange(60), seconds=rng.randrange(60),
            )
            dropoff = pickup + timedelta(minutes=rng.randint(2, 65))
            distance = round(rng.uniform(0.6, 24.0), 3)
            fare = round(3.0 + distance * rng.uniform(2.0, 4.2), 2)
            total = round(fare + rng.uniform(1.0, 9.0), 2)
            # Deliberately inject a small, countable DQ failure sample.
            if i % 83 == 0:
                distance = 0.0
            if i % 127 == 0:
                total = -1.0
            rows.append({
                "VendorID": rng.choice([1, 2]),
                "tpep_pickup_datetime": pickup,
                "tpep_dropoff_datetime": dropoff,
                "passenger_count": rng.choice([1, 1, 1, 2, 3]),
                "trip_distance": distance,
                "RatecodeID": 1,
                "store_and_fwd_flag": "N",
                "PULocationID": rng.randint(1, 263),
                "DOLocationID": rng.randint(1, 263),
                "payment_type": rng.choice([1, 1, 1, 2, 3]),
                "fare_amount": fare,
                "extra": 0.0,
                "mta_tax": 0.5,
                "tip_amount": round(fare * 0.1, 2),
                "tolls_amount": 0.0,
                "improvement_surcharge": 1.0,
                "total_amount": total,
                "congestion_surcharge": 2.5,
                "airport_fee": 0.0,
            })
        pd.DataFrame(rows).to_parquet(parquet_path(month), index=False)
        print(f"Synthetic demo data written: {parquet_path(month)} ({rows_per_month} rows)")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--rows-per-month", type=int, default=2000)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    if a.rows_per_month < 1:
        raise SystemExit("--rows-per-month must be >=1")
    generate(a.rows_per_month, a.seed)
