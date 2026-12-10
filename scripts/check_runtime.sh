#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

echo '== PostgreSQL and loaded monthly facts =='
docker compose exec -T db pg_isready -U taxi -d taxi
.venv/bin/python -m taxi_pipeline.cli validate

echo '== Kafka cluster and topic metadata =='
docker compose --profile streaming ps
docker compose exec -T kafka1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:19092 \
  --describe --topic taxi-trips-stream

echo '== Streaming storage summaries =='
docker compose exec -T db psql -U taxi -d taxi -c \
  'SELECT COUNT(*) AS unique_stream_events, COUNT(*) FILTER (WHERE is_late) AS late_events FROM stream.taxi_events_raw'
docker compose exec -T db psql -U taxi -d taxi -c \
  'SELECT COUNT(*) AS window_rows, COALESCE(SUM(trip_count),0) AS overlapping_event_contributions FROM stream.taxi_window_agg'
