"""Offline static assessment contract tests; Docker integration still required locally."""
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_schema_meets_star_model_and_operational_contract():
    sql = (ROOT / "sql" / "schema.sql").read_text()
    for name in ("fact_taxi_trips", "dim_date", "dim_hour", "dim_zone", "dim_payment",
                 "pipeline_runs", "rejection_summary", "taxi_events_raw", "taxi_window_agg",
                 "stream_watermarks"):
        assert name in sql
    assert "UNIQUE (source_month, source_row_number)" in sql
    assert "ON CONFLICT" in sql


def test_compose_defines_three_distinct_kafka_nodes_and_monitoring():
    config = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    services = config["services"]
    for svc in ("db", "kafka1", "kafka2", "kafka3", "prometheus", "grafana"):
        assert svc in services
    ids = [services[f"kafka{i}"]["environment"]["KAFKA_NODE_ID"] for i in (1,2,3)]
    assert ids == [1, 2, 3]


def test_grafana_json_provisioning_valid():
    document = json.loads((ROOT / "monitoring/grafana/dashboards/taxi_stream.json").read_text())
    title_set = {panel["title"] for panel in document["panels"]}
    assert any("Broker" in title for title in title_set)
    assert any("Lag" in title for title in title_set)
    assert any("Throughput" in title for title in title_set)


def test_required_sql_metrics_present():
    metrics = (ROOT / "sql" / "metrics.sql").read_text().lower()
    for expression in ("fare_amount", "trip_distance_miles", "payment_name", "hour_label"):
        assert expression in metrics
