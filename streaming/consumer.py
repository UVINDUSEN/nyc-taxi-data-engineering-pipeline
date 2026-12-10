"""Kafka -> PostgreSQL stream processing with event-time sliding windows.

Guarantees for the local demo:
 - manual offset commits happen after successful PostgreSQL commit;
 - a unique event_id prevents replays/duplicate aggregation;
 - each raw insert, watermark advancement and 5 upserts share a transaction;
 - late arrivals beyond watermark-120s go to raw storage, not aggregates;
 - malformed messages go to a durable Kafka DLQ before offset commit;
 - lag is reported by kafka-exporter; throughput and errors via Prometheus.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from kafka import KafkaConsumer, KafkaProducer
from prometheus_client import Counter, Histogram, start_http_server

from streaming.windows import is_late, window_starts
from taxi_pipeline.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_TOPIC,
)
from taxi_pipeline.db import connect, initialize_schema
from taxi_pipeline.logging_utils import get_logger

logger = get_logger(__name__)
CONSUMED = Counter("taxi_consumed_events_total", "Events inserted into raw PostgreSQL table")
DUPLICATES = Counter("taxi_duplicate_events_total", "Duplicate source event_id values")
LATE = Counter("taxi_late_events_total", "Late events stored raw but excluded from windows")
ERRORS = Counter("taxi_processing_errors_total", "Processing and database failures")
DLQ = Counter("taxi_dlq_events_total", "Malformed events forwarded to Kafka DLQ")
PROCESSING_DELAY = Histogram(
    "taxi_processing_delay_seconds", "Elapsed seconds between event time and DB ingestion",
    buckets=(0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, float("inf")),
)


def validate_event(value: dict) -> dict:
    if not isinstance(value, dict) or value.get("schema_version") != 1:
        raise ValueError("Unsupported event schema/version")
    try:
        event_id = str(value["event_id"])
        event_time = datetime.fromisoformat(value["event_time"].replace("Z", "+00:00"))
        original = datetime.fromisoformat(value["source_pickup_datetime"])
        zone = int(value["pickup_zone_id"])
        payment = int(value["payment_type"])
        miles = Decimal(str(value["trip_distance_miles"]))
        fare = Decimal(str(value["fare_amount"]))
        total = Decimal(str(value["total_amount"]))
    except (KeyError, TypeError, AttributeError, ValueError, InvalidOperation) as exc:
        raise ValueError("Malformed event fields") from exc
    if not event_id or event_id in ("None", "nan") or len(event_id) > 128:
        raise ValueError("Invalid event_id")
    if event_time.tzinfo is None or original.tzinfo is not None:
        raise ValueError("event_time must be UTC-aware, original pickup timestamp naive")
    if not 1 <= zone <= 265 or not 0 <= payment <= 6:
        raise ValueError("Invalid zone or payment type")
    if (Decimal(str(value["pickup_zone_id"])) != zone or
            Decimal(str(value["payment_type"])) != payment):
        raise ValueError("Non-integral zone or payment code")
    if not (miles.is_finite() and fare.is_finite() and total.is_finite()):
        raise ValueError("Non-finite numeric value")
    if not (0 < miles <= 100 and 0 <= fare <= 2000 and 0 <= total <= 5000):
        raise ValueError("Invalid monetary amount / distance")
    return {
        "event_id": event_id, "event_time": event_time, "source_pickup_datetime": original,
        "pickup_zone_id": zone, "payment_type": payment, "trip_distance_miles": miles,
        "fare_amount": fare, "total_amount": total,
    }


def store_event(conn, event: dict, allowed_lateness: int) -> str:
    """Return 'inserted', 'late', or 'duplicate', in a single durable transaction."""
    if allowed_lateness < 0:
        raise ValueError("allowed_lateness cannot be negative")
    with conn:  # commits all DB changes together; rolls back on any failure
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO stream.taxi_events_raw
                 (event_id, event_time, source_pickup_datetime, pickup_zone_id,
                  payment_type, trip_distance_miles, fare_amount, total_amount)
                 VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                 ON CONFLICT (event_id) DO NOTHING RETURNING event_id""",
                (event["event_id"], event["event_time"], event["source_pickup_datetime"],
                 event["pickup_zone_id"], event["payment_type"], event["trip_distance_miles"],
                 event["fare_amount"], event["total_amount"]),
            )
            if cur.fetchone() is None:
                return "duplicate"

            # Demo-wide watermark persists through restarts. This serialized row is a
            # deliberate local simplification, NOT a 50k events/s cloud design.
            cur.execute(
                """INSERT INTO stream.stream_watermarks (stream_name, max_event_time)
                   VALUES (%s,%s)
                   ON CONFLICT (stream_name) DO UPDATE SET
                     max_event_time = GREATEST(stream.stream_watermarks.max_event_time,
                                               EXCLUDED.max_event_time)
                   RETURNING max_event_time""",
                (KAFKA_TOPIC, event["event_time"]),
            )
            max_time = cur.fetchone()[0]
            if is_late(event["event_time"], max_time, allowed_lateness):
                cur.execute(
                    "UPDATE stream.taxi_events_raw SET is_late=TRUE WHERE event_id=%s",
                    (event["event_id"],),
                )
                return "late"

            windows = window_starts(event["event_time"])
            for start in windows:
                cur.execute(
                    """INSERT INTO stream.taxi_window_agg
                       (window_start, window_end, pickup_zone_id, trip_count, total_revenue)
                       VALUES (%s,%s,%s,1,%s)
                       ON CONFLICT (window_start, pickup_zone_id) DO UPDATE SET
                       trip_count = stream.taxi_window_agg.trip_count + 1,
                       total_revenue = stream.taxi_window_agg.total_revenue + EXCLUDED.total_revenue,
                       last_updated = NOW()""",
                    (start, start + timedelta(minutes=5), event["pickup_zone_id"],
                     event["total_amount"]),
                )
    return "inserted"


def consume() -> None:
    initialize_schema()
    start_http_server(8000, addr="0.0.0.0")
    servers = KAFKA_BOOTSTRAP_SERVERS.split(",")
    lateness = int(os.getenv("STREAM_ALLOWED_LATENESS_SECONDS", "120"))
    consumer = KafkaConsumer(
        KAFKA_TOPIC, bootstrap_servers=servers, group_id=KAFKA_CONSUMER_GROUP,
        auto_offset_reset="earliest", enable_auto_commit=False,
        max_poll_records=100, consumer_timeout_ms=0,
    )
    dead_letter_producer = KafkaProducer(
        bootstrap_servers=servers, acks="all", retries=5,
        value_serializer=lambda record: json.dumps(record).encode("utf8"),
    )
    conn = connect()
    logger.info("consumer_started topic=%s group=%s lateness_seconds=%s",
                KAFKA_TOPIC, KAFKA_CONSUMER_GROUP, lateness)
    try:
        while True:
            messages = consumer.poll(timeout_ms=1000, max_records=100)
            for partition, records in messages.items():
                for message in records:
                    try:
                        raw = json.loads(message.value.decode("utf8"))
                        event = validate_event(raw)
                    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                        # Malformed events are NOT silently skipped; DLQ ACK is required.
                        dead_letter_producer.send(
                            "taxi-trips-dlq",
                            value={"error": str(exc), "original_topic": message.topic,
                                   "partition": message.partition, "offset": message.offset,
                                   "raw": message.value.decode("utf8", errors="replace")[:8000]},
                        ).get(timeout=30)
                        DLQ.inc()
                        logger.warning("poison_event_sent_to_dlq offset=%s", message.offset)
                        continue
                    try:
                        result = store_event(conn, event, lateness)
                    except Exception:
                        ERRORS.inc()
                        logger.exception("database_write_failed event_id=%s", event["event_id"])
                        raise  # Do not commit Kafka offsets when database insert failed
                    if result == "inserted":
                        CONSUMED.inc()
                    elif result == "duplicate":
                        DUPLICATES.inc()
                    else:
                        CONSUMED.inc()  # late events are still stored as raw
                        LATE.inc()
                    delay = max(0.0, (datetime.now(timezone.utc) -
                                      event["event_time"].astimezone(timezone.utc)).total_seconds())
                    PROCESSING_DELAY.observe(delay)
            if messages:
                consumer.commit()  # only after all corresponding DB or DLQ ACKs
    except KeyboardInterrupt:
        logger.info("consumer_interrupted")
    finally:
        conn.close()
        dead_letter_producer.flush(timeout=30)
        dead_letter_producer.close()
        consumer.close()


if __name__ == "__main__":
    consume()
