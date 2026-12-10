from datetime import datetime, timedelta

import pandas as pd

from taxi_pipeline.cleaning import clean_batch, to_stream_event


def source_data():
    pickup = datetime(2023, 1, 12, 18, 25)
    return pd.DataFrame([{
        "VendorID": 2,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + timedelta(minutes=12),
        "passenger_count": 1,
        "trip_distance": 3.2,
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "fare_amount": 12.50,
        "total_amount": 18.25,
    }])


def test_valid_row_maps_dimensional_columns():
    clean, reasons = clean_batch(source_data(), "2023-01", 100)
    assert len(clean) == 1 and not reasons
    row = clean.iloc[0]
    assert row["source_row_number"] == 100
    assert row["pickup_date_key"] == 20230112
    assert row["pickup_hour_key"] == 18
    assert row["pickup_zone_id"] == 161
    assert row["duration_minutes"] == 12
    assert row["fare_amount"] == 12.50


def test_rejections_are_mutually_exclusive_and_count_all_invalid_rows():
    good = source_data()
    invalid_distance = good.copy()
    invalid_distance["trip_distance"] = 0
    invalid_amount = good.copy()
    invalid_amount["total_amount"] = -3
    invalid_time = good.copy()
    invalid_time["tpep_dropoff_datetime"] = datetime(2023, 1, 12, 1, 0)
    outside_month = good.copy()
    outside_month["tpep_pickup_datetime"] = datetime(2023, 2, 12, 1, 0)
    invalid_zone = good.copy()
    invalid_zone["PULocationID"] = 0
    combined = pd.concat([good, invalid_distance, invalid_amount, invalid_time,
                          outside_month, invalid_zone], ignore_index=True)
    clean, counts = clean_batch(combined, "2023-01", 1000)
    assert len(clean) == 1
    assert sum(counts.values()) == 5
    assert counts == {"invalid_distance": 1, "invalid_amount": 1,
                      "invalid_duration": 1, "outside_source_month": 1,
                      "invalid_zone": 1}
    assert list(clean["source_row_number"]) == [1000]


def test_same_business_rows_have_different_replay_safe_ids():
    same = pd.concat([source_data(), source_data()], ignore_index=True)
    clean, counts = clean_batch(same, "2023-01", row_offset=20)
    assert not counts
    assert list(clean["source_row_number"]) == [20, 21]
    ev1 = to_stream_event(clean.iloc[0].to_dict(), "2026-11-01T12:00:00+00:00")
    ev2 = to_stream_event(clean.iloc[1].to_dict(), "2026-11-01T12:00:00+00:00")
    assert ev1["event_id"] == "2023-01:20"
    assert ev2["event_id"] == "2023-01:21"


def test_unknown_payment_gets_unknown_dimension_instead_of_fk_failure():
    df = source_data()
    df["payment_type"] = 999
    clean, _ = clean_batch(df, "2023-01")
    assert clean.iloc[0]["payment_type"] == 5


def test_missing_required_column_raises_clear_error():
    df = source_data().drop(columns=["fare_amount"])
    try:
        clean_batch(df, "2023-01")
    except ValueError as exc:
        assert "fare_amount" in str(exc)
    else:
        raise AssertionError("Expected a missing-column error")


def test_fractional_optional_vendor_and_passenger_become_null():
    df = source_data()
    df["VendorID"] = 2.5
    df["passenger_count"] = 1.25
    clean, counts = clean_batch(df, "2023-01")
    assert not counts
    assert pd.isna(clean.iloc[0]["vendor_id"])
    assert pd.isna(clean.iloc[0]["passenger_count"])


def test_null_or_bad_pickup_timestamp_is_rejected_not_crash():
    df = source_data()
    df["tpep_pickup_datetime"] = None
    clean, counts = clean_batch(df, "2023-01")
    assert clean.empty
    assert counts["invalid_timestamp"] == 1
