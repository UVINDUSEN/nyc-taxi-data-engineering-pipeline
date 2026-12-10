"""Vectorized, deterministic quality rules shared by batch and stream replay.

First-failing-rule rejection reasons are exclusive, so their counts add up exactly
and a parquet row keeps its original source_row_number after rows are rejected.
"""
from __future__ import annotations

from collections import Counter
from typing import Any

import pandas as pd

# Required in NYC TLC Yellow Taxi data (2023-01 and 2023-02).
INPUT_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
    "payment_type", "fare_amount", "total_amount",
]

STAGE_COLUMNS = [
    "source_month", "source_row_number", "pickup_date_key", "pickup_hour_key",
    "pickup_zone_id", "dropoff_zone_id", "payment_type", "vendor_id",
    "passenger_count", "pickup_datetime", "dropoff_datetime",
    "trip_distance_miles", "duration_minutes", "fare_amount", "total_amount",
]


def clean_batch(
    raw: pd.DataFrame, source_month: str, row_offset: int = 0
) -> tuple[pd.DataFrame, Counter[str]]:
    """Return clean rows and mutually exclusive reason counts.

    Policy: restrict pickup to source month; positive distance <=100 miles;
    nonnegative fares; valid zones; duration >0 and <=12h; no negative total.
    This is an analytical data-quality choice, not a claim all excluded trips are fake.
    """
    missing = sorted(set(INPUT_COLUMNS) - set(raw.columns))
    if missing:
        raise ValueError(f"Missing required TLC columns: {', '.join(missing)}")

    df = raw[INPUT_COLUMNS].copy()
    df["source_month"] = source_month
    df["source_row_number"] = range(row_offset, row_offset + len(df))
    df["pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
    df["dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")

    for col in (
        "trip_distance", "fare_amount", "total_amount", "PULocationID", "DOLocationID",
        "VendorID", "passenger_count", "payment_type",
    ):
        df[col] = pd.to_numeric(df[col], errors="coerce")

    duration = (df["dropoff_datetime"] - df["pickup_datetime"]).dt.total_seconds() / 60
    reasons = pd.Series("valid", index=df.index, dtype="object")

    def reject(reason: str, bad: pd.Series) -> None:
        eligible = reasons.eq("valid") & bad.fillna(True)
        reasons.loc[eligible] = reason

    reject("invalid_timestamp", df["pickup_datetime"].isna() | df["dropoff_datetime"].isna())
    reject("outside_source_month", df["pickup_datetime"].dt.strftime("%Y-%m").ne(source_month))
    reject("invalid_duration", duration.isna() | (duration <= 0) | (duration > 720))
    reject("invalid_distance", df["trip_distance"].isna() | (df["trip_distance"] <= 0) |
           (df["trip_distance"] > 100))
    reject("invalid_amount", df["fare_amount"].isna() | df["total_amount"].isna() |
           (df["fare_amount"] < 0) | (df["fare_amount"] > 2000) |
           (df["total_amount"] < 0) | (df["total_amount"] > 5000))
    reject("invalid_zone", df["PULocationID"].isna() | df["DOLocationID"].isna() |
           ~df["PULocationID"].between(1, 265) |
           ~df["DOLocationID"].between(1, 265) |
           (df["PULocationID"] % 1 != 0) | (df["DOLocationID"] % 1 != 0))

    counts: Counter[str] = Counter(reasons[reasons.ne("valid")].value_counts().to_dict())
    df = df.loc[reasons.eq("valid")].copy()

    if df.empty:
        return pd.DataFrame(columns=STAGE_COLUMNS), counts

    df["pickup_date_key"] = df["pickup_datetime"].dt.strftime("%Y%m%d").astype("int32")
    df["pickup_hour_key"] = df["pickup_datetime"].dt.hour.astype("int16")
    df["pickup_zone_id"] = df["PULocationID"].astype("int32")
    df["dropoff_zone_id"] = df["DOLocationID"].astype("int32")
    df["payment_type"] = df["payment_type"].where(df["payment_type"].isin(range(7)), 5)
    df["payment_type"] = df["payment_type"].astype("int16")
    df["vendor_id"] = df["VendorID"].where(
        df["VendorID"].between(1, 10) & (df["VendorID"] % 1 == 0)
    ).astype("Int16")
    df["passenger_count"] = df["passenger_count"].where(
        df["passenger_count"].between(0, 10) & (df["passenger_count"] % 1 == 0)
    ).astype("Int16")
    df["duration_minutes"] = duration.loc[df.index].round(3)
    df["trip_distance_miles"] = df["trip_distance"].round(3)
    df["fare_amount"] = df["fare_amount"].round(2)
    df["total_amount"] = df["total_amount"].round(2)

    return df[STAGE_COLUMNS].copy(), counts


def to_stream_event(row: dict[str, Any], event_time_iso: str) -> dict[str, Any]:
    """Convert a normalized data row into versioned JSON for Kafka."""
    pickup = row["pickup_datetime"]
    if hasattr(pickup, "isoformat"):
        pickup = pickup.isoformat()
    return {
        "schema_version": 1,
        "event_id": f"{row['source_month']}:{int(row['source_row_number'])}",
        "event_time": event_time_iso,
        "source_pickup_datetime": pickup,
        "pickup_zone_id": int(row["pickup_zone_id"]),
        "payment_type": int(row["payment_type"]),
        "trip_distance_miles": float(row["trip_distance_miles"]),
        "fare_amount": float(row["fare_amount"]),
        "total_amount": float(row["total_amount"]),
    }
