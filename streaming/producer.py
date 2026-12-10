"""Live taxi simulator: play Parquet records at 10-50 events/s into Kafka.

Event time is NOW minus bounded jitter, not the historical pickup timestamp. This
creates meaningful current live windows while preserving the original TLC time.
Stable source-row event_ids support replay/de-duplication.
"""
from __future__ import annotations

import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from prometheus_client import Counter, start_http_server

from taxi_pipeline.cleaning import clean_batch, to_stream_event
from taxi_pipeline.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, MONTHS
from taxi_pipeline.logging_utils import get_logger
from taxi_pipeline.source import iter_month_batches

logger = get_logger(__name__)
PRODUCED = Counter("taxi_produced_events_total", "Events acknowledged by Kafka")
SEND_ERRORS = Counter("taxi_producer_errors_total", "Producer failed sends")


def rows_to_stream(months: tuple[str, ...]):
    """Iterate clean rows without loading the entire dataset in memory."""
    sources = [iter(iter_month_batches(month, batch_size=4_000)) for month in months]
    active = [True] * len(sources)
    while any(active):
        for i, batches in enumerate(sources):
            if not active[i]:
                continue
            try:
                frame, offset = next(batches)
            except StopIteration:
                active[i] = False
                continue
            clean, _ = clean_batch(frame, source_month=months[i], row_offset=offset)
            for row in clean.to_dict("records"):
                yield row


def stream(rate: int, max_events: int, jitter_seconds: int, late_every: int) -> None:
    if not 10 <= rate <= 50:
        raise ValueError("--rate must be 10 to 50 events/s as required by the assessment")
    if max_events < 0 or jitter_seconds < 0 or late_every < 0:
        raise ValueError("--max-events, --jitter-seconds and --late-every cannot be negative")
    rng = random.Random(42)
    start_http_server(8001, addr="0.0.0.0")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        key_serializer=lambda key: str(key).encode("utf8"),
        value_serializer=lambda obj: json.dumps(obj, separators=(",", ":")).encode("utf8"),
        acks="all", retries=5, max_in_flight_requests_per_connection=1,
        compression_type="gzip", linger_ms=10,
    )
    produced = 0
    interval = 1 / rate
    next_time = time.monotonic()
    logger.info("producer_started target_rate=%s topic=%s", rate, KAFKA_TOPIC)
    try:
        for row in rows_to_stream(MONTHS):
            if max_events and produced >= max_events:
                break
            jitter = rng.randint(0, jitter_seconds)
            if late_every and (produced + 1) % late_every == 0:
                jitter += 240  # deliberate event older than 120s watermark
            event_time = datetime.now(timezone.utc) - timedelta(seconds=jitter)
            payload = to_stream_event(row, event_time.isoformat())
            try:
                # Wait for broker ACK; ensures retries are visible and avoids silent loss.
                producer.send(
                    KAFKA_TOPIC, key=payload["pickup_zone_id"], value=payload
                ).get(timeout=30)
            except Exception:
                SEND_ERRORS.inc()
                logger.exception("kafka_publish_failed event_id=%s", payload["event_id"])
                raise
            PRODUCED.inc()
            produced += 1
            if produced % 100 == 0:
                logger.info("producer_progress count=%s", produced)
            next_time += interval
            delay = next_time - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        logger.info("producer_finished count=%s", produced)
    except KeyboardInterrupt:
        logger.info("producer_interrupted count=%s", produced)
    finally:
        producer.flush(timeout=30)
        producer.close()


def main():
    p = argparse.ArgumentParser(description="Replay real TLC parquet into live Kafka")
    p.add_argument("--rate", type=int, default=20)
    p.add_argument("--max-events", type=int, default=0,
                   help="0 = play the complete downloaded dataset")
    p.add_argument("--jitter-seconds", type=int, default=35)
    p.add_argument("--late-every", type=int, default=100,
                   help="Inject a >120s-late event every N events; 0 disables")
    a = p.parse_args()
    stream(a.rate, a.max_events, a.jitter_seconds, a.late_every)


if __name__ == "__main__":
    main()
