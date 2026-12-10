-- Re-runnable schema for NYC Taxi Engineering Assessment.
-- NYC TLC trip timestamps are published as naive New York local wall-clock times.
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS etl;
CREATE SCHEMA IF NOT EXISTS stream;

CREATE TABLE IF NOT EXISTS mart.dim_date (
    date_key INTEGER PRIMARY KEY,              -- YYYYMMDD
    calendar_date DATE NOT NULL UNIQUE,
    year_num SMALLINT NOT NULL,
    month_num SMALLINT NOT NULL,
    day_num SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,             -- ISO 1=Monday, 7=Sunday
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS mart.dim_hour (
    hour_key SMALLINT PRIMARY KEY CHECK (hour_key BETWEEN 0 AND 23),
    hour_label TEXT NOT NULL,
    day_part TEXT NOT NULL
);

INSERT INTO mart.dim_hour (hour_key, hour_label, day_part)
SELECT h, lpad(h::text, 2, '0') || ':00',
       CASE WHEN h BETWEEN 5 AND 11 THEN 'Morning'
            WHEN h BETWEEN 12 AND 16 THEN 'Afternoon'
            WHEN h BETWEEN 17 AND 20 THEN 'Evening'
            ELSE 'Night' END
FROM generate_series(0,23) AS h
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS mart.dim_zone (
    zone_id INTEGER PRIMARY KEY,
    borough TEXT NOT NULL DEFAULT 'Unknown',
    zone_name TEXT NOT NULL DEFAULT 'Unknown',
    service_zone TEXT NOT NULL DEFAULT 'Unknown'
);

CREATE TABLE IF NOT EXISTS mart.dim_payment (
    payment_type SMALLINT PRIMARY KEY,
    payment_name TEXT NOT NULL
);

INSERT INTO mart.dim_payment (payment_type, payment_name) VALUES
    (0,'Flex Fare'), (1,'Credit Card'), (2,'Cash'),
    (3,'No Charge'), (4,'Dispute'), (5,'Unknown'), (6,'Voided Trip')
ON CONFLICT (payment_type) DO UPDATE SET payment_name = EXCLUDED.payment_name;

CREATE TABLE IF NOT EXISTS mart.fact_taxi_trips (
    trip_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_month CHAR(7) NOT NULL,
    source_row_number BIGINT NOT NULL CHECK (source_row_number >= 0),
    pickup_date_key INTEGER NOT NULL REFERENCES mart.dim_date(date_key),
    pickup_hour_key SMALLINT NOT NULL REFERENCES mart.dim_hour(hour_key),
    pickup_zone_id INTEGER NOT NULL REFERENCES mart.dim_zone(zone_id),
    dropoff_zone_id INTEGER NOT NULL REFERENCES mart.dim_zone(zone_id),
    payment_type SMALLINT NOT NULL REFERENCES mart.dim_payment(payment_type),
    vendor_id SMALLINT,
    passenger_count SMALLINT,
    pickup_datetime TIMESTAMP NOT NULL,
    dropoff_datetime TIMESTAMP NOT NULL,
    trip_distance_miles NUMERIC(12,3) NOT NULL CHECK (trip_distance_miles > 0),
    duration_minutes NUMERIC(12,3) NOT NULL CHECK (duration_minutes > 0),
    fare_amount NUMERIC(12,2) NOT NULL CHECK (fare_amount >= 0),
    total_amount NUMERIC(12,2) NOT NULL CHECK (total_amount >= 0),
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_taxi_source_row UNIQUE (source_month, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_trips_date_hour ON mart.fact_taxi_trips (pickup_date_key, pickup_hour_key);
CREATE INDEX IF NOT EXISTS idx_trips_payment_date ON mart.fact_taxi_trips (payment_type, pickup_date_key);
CREATE INDEX IF NOT EXISTS idx_trips_pickup_zone_date ON mart.fact_taxi_trips (pickup_zone_id, pickup_date_key);

CREATE TABLE IF NOT EXISTS etl.pipeline_runs (
    run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_name TEXT NOT NULL DEFAULT 'nyc_taxi_batch',
    source_month CHAR(7) NOT NULL,
    status TEXT NOT NULL DEFAULT 'RUNNING' CHECK (status IN ('RUNNING','SUCCEEDED','FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    extracted_rows BIGINT NOT NULL DEFAULT 0,
    valid_rows BIGINT NOT NULL DEFAULT 0,
    rejected_rows BIGINT NOT NULL DEFAULT 0,
    inserted_rows BIGINT NOT NULL DEFAULT 0,
    error_message TEXT
);
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started ON etl.pipeline_runs (started_at DESC);

CREATE TABLE IF NOT EXISTS etl.rejection_summary (
    run_id BIGINT NOT NULL REFERENCES etl.pipeline_runs(run_id) ON DELETE CASCADE,
    reason TEXT NOT NULL,
    rejected_count BIGINT NOT NULL CHECK (rejected_count >= 0),
    PRIMARY KEY (run_id, reason)
);

CREATE TABLE IF NOT EXISTS stream.taxi_events_raw (
    event_id TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,            -- simulated LIVE event time in UTC
    source_pickup_datetime TIMESTAMP NOT NULL, -- original NYC local trip time
    pickup_zone_id INTEGER NOT NULL,
    payment_type SMALLINT NOT NULL,
    trip_distance_miles NUMERIC(12,3) NOT NULL,
    fare_amount NUMERIC(12,2) NOT NULL,
    total_amount NUMERIC(12,2) NOT NULL,
    is_late BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_stream_raw_time ON stream.taxi_events_raw (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_stream_raw_zone_time ON stream.taxi_events_raw (pickup_zone_id, event_time DESC);

-- Five-minute windows calculated every minute (5 overlapping windows per in-time event).
CREATE TABLE IF NOT EXISTS stream.taxi_window_agg (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    pickup_zone_id INTEGER NOT NULL,
    trip_count BIGINT NOT NULL DEFAULT 0,
    total_revenue NUMERIC(18,2) NOT NULL DEFAULT 0,
    last_updated TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, pickup_zone_id)
);

-- Single demo-wide high-water mark: scalable production version must shard this state.
CREATE TABLE IF NOT EXISTS stream.stream_watermarks (
    stream_name TEXT PRIMARY KEY,
    max_event_time TIMESTAMPTZ NOT NULL
);
