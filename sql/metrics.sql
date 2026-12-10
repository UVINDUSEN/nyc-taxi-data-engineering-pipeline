-- Business KPI #1. Weighted fare per mile = SUM(fare)/SUM(distance), not AVG(fare/distance).
SELECT ROUND(SUM(fare_amount) / NULLIF(SUM(trip_distance_miles), 0), 2) AS usd_per_mile
FROM mart.fact_taxi_trips;

-- Business KPI #2. Peak hours by count of rides, New York local time.
SELECT h.hour_label, h.day_part, COUNT(*) AS trip_count
FROM mart.fact_taxi_trips AS f
JOIN mart.dim_hour AS h ON h.hour_key = f.pickup_hour_key
GROUP BY h.hour_key, h.hour_label, h.day_part
ORDER BY trip_count DESC, h.hour_label;

-- Business KPI #3. Total reported revenue by payment category. TLC total_amount excludes cash tips.
SELECT p.payment_name, COUNT(*) AS trip_count,
       ROUND(SUM(f.total_amount),2) AS total_revenue_usd
FROM mart.fact_taxi_trips f
JOIN mart.dim_payment p ON p.payment_type = f.payment_type
GROUP BY p.payment_name
ORDER BY total_revenue_usd DESC;

-- Bonus: monitoring and data quality.
SELECT source_month, status, extracted_rows, valid_rows, rejected_rows, inserted_rows,
       started_at, finished_at
FROM etl.pipeline_runs
ORDER BY run_id DESC LIMIT 10;

-- Bonus: latest five-minute overlapping live windows.
SELECT window_start, window_end, pickup_zone_id, trip_count, total_revenue
FROM stream.taxi_window_agg
ORDER BY window_start DESC, trip_count DESC LIMIT 25;
