# Random-Code-Question Study Guide

The assessment explicitly says AI tools may be used but **you must explain any randomly selected code segment**. Read these explanations and practice opening the corresponding lines in the IDE.

## 1. If interviewer asks: "Walk me through your ETL"

Start `taxi_pipeline/flow.py`:

1. `@flow` is the top-level Prefect workflow. It sequences schema initialization and each month for reliable laptop use; Prefect records state transitions.
2. `@task(retries=1...)` wraps the month run with retries on transient failure. An extra attempt is safe because of source-key uniqueness. The flow `on_failure` hook writes a structured log.
3. `iter_month_batches()` reads the Parquet file in batches (20,000 source rows by default) rather than loading 6 million+ into RAM.
4. `clean_batch()` returns accepted records and an exclusive per-reason reject Counter. The original parquet row number is assigned *before* bad rows are filtered.
5. `bulk_load()` uses PostgreSQL `COPY` into a temporary stage, then inserts dimension keys, then facts; all within one transaction.
6. `finish_run()` updates the audit entry with end time, inserted/valid/rejected counts, success/failure and any error text.

**Question: Why an audit run ID if the fact key already exists?** The fact key guarantees idempotency for data; audit IDs keep every attempt separate so operations can distinguish a rerun, a partial failure and a true new load.

## 2. "Explain this Pandas mask"

Example `df['trip_distance'] <= 0`: it marks zero/negative miles as excluded from analytics. `reasons.eq('valid') & bad` ensures each row receives **only its first failing rule**, which makes `extracted = valid + rejected` auditable. Nulls are converted with `pd.to_numeric(..., errors='coerce')` and explicitly checked rather than causing crashes. Sample rows are assigned original source offsets before filtering.

**Question: What if the fare is negative because it's a legitimate refund?** It is excluded from this curated nonnegative-fare analytical mart. The original Parquet is retained and can feed a separate refunds/corrections fact. I do not pretend every negative value is corrupted.

## 3. "Why a star schema, not one flat table?"

The fact stores quantitative events (amounts, miles, durations) and dimension foreign keys. `dim_date` and `dim_hour` support efficient time slicing; `dim_zone` supports repeated geographies without storing textual labels in millions of facts; `dim_payment` standardizes payment descriptions. Star schemas make group-by queries and schema governance simpler, at the expense of additional joins.

**Question: Why zone dimension used twice?** Pickup and dropoff zones play different **roles** but share the same reference dictionary. Two foreign keys link to the same dimension; no need to duplicate the zone table.

## 4. "What does ON CONFLICT DO NOTHING do?"

In `db.py`, after copying clean records into a session-local staging table, facts insert with `ON CONFLICT (source_month, source_row_number) DO NOTHING`. A retry of the same Parquet does not double count those trips. It does **not** prove two visually identical taxi rides are actually duplicates, because identity comes from source row position, not content.

**Question: Does it handle upstream file changes?** No, not safely if the file is reordered. Production should immutable-version source files/checksums and incorporate source version into key/lineage, with controlled backfill of corrected facts.

## 5. "Why weighted average fare per mile?"

For ride A: 1 mile, $5; ride B: 10 miles, $20. The per-trip mean of $/mile is `(5 + 2) / 2 = $3.50/mile`. A fleet-wide weighted fare per mile is `(5+20)/(1+10) ≈ $2.27/mile`, a ratio of total fares to total distance. We choose the latter for a business KPI. `NULLIF` prevents divide-by-zero in SQL.

## 6. "Explain the Kafka config"

`KAFKA_NODE_ID` uniquely identifies each broker. `KAFKA_PROCESS_ROLES=broker,controller` enables a simple 3-node KRaft demo. `CONTROLLER_QUORUM_VOTERS` lists controller members; `KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL` makes broker-to-broker communication use Docker DNS. `EXTERNAL://localhost:29092/39092/49092` lets Python on the laptop connect to all three. `min.insync.replicas=2`, topic RF3 and producer `acks=all` ensure a write is acknowledged only under the required in-sync-replica conditions. Do not claim complete fault tolerance if cluster has lost its quorum.

**Question: Why six partitions?** It permits parallelism greater than the broker count and is more interesting to demonstrate consumer groups. Six is a local engineering choice, not a throughput-optimized production finding.

## 7. "Show where you implement streaming windows"

`streaming/windows.py` returns starts `[10:07, 10:06, 10:05, 10:04, 10:03]` for a `10:07:35` event when the window is five minutes and slides one minute. Each start defines a half-open `[start, start+5m)` window. In `consumer.py`, each on-time event is written to raw storage *and* upserts five `(window_start, pickup_zone_id)` rows.

**Question: Can I sum trip_count across the 5 windows?** No; sliding windows overlap. One ride is deliberately represented in five windows, so adding across windows counts it five times. Use each window independently or query raw unique event IDs.

## 8. "What is a watermark and what if events arrive late?"

The consumer stores the largest live event time seen so far in `stream.stream_watermarks` and treats an event older than `max_time - 120 seconds` as late. Out-of-order events inside that tolerance still contribute to window aggregates. Older events are kept raw with `is_late=true` for audit, but do not change an already settled summary.

**Question: Why not use original 2023 pickup time as Kafka event time?** Because this is an explicitly simulated live stream; 2023-time windows would not appear on a current Grafana dashboard. We preserve the historical pickup time in a separate field for traceability.

## 9. "What happens if consumer writes DB but crashes before commit?"

Offsets are committed **after** the DB transaction, so Kafka redelivers. The second delivery attempts to insert the same unique event ID; `ON CONFLICT DO NOTHING` returns no row, so the consumer does not update any aggregate again. This achieves idempotent database effects for stable IDs. It is at-least-once Kafka processing, not universal exactly-once semantics.

## 10. "Why do you need dead-letter queue?"

Bad JSON or unsupported event schema should not block a Kafka partition indefinitely. `consumer.py` sends the original payload, position, and reason into `taxi-trips-dlq` and waits for its ACK before committing the source offset. Database timeouts are **not** routed to DLQ; those failures should retry so valid business events are not lost.

## 11. "How do you control backpressure?"

At 20 events/s, processing one PostgreSQL transaction per message is simple and allows precise offset ordering. `max_poll_records=100` bounds messages retrieved in one iteration. When the database slows, the consumer falls behind and lag rises: that's observable backpressure from downstream storage. Production moves aggregation to a scalable stateful engine and batch sinks, and scales Kafka consumers by partition.

## 12. "Explain your Prometheus metrics"

Kafka Exporter exposes broker count and partition/group lag. The Python producer increments `taxi_produced_events_total` when Kafka acknowledges a send. The consumer increments `taxi_consumed_events_total` after raw DB commit, plus duplicate, late, and error counters. A Prometheus Histogram tracks event-time-to-processing delay. Grafana uses `rate(counter[1m])` for events/second and `histogram_quantile()` for p95 delay. Metrics are *operational*, not a substitute for verifying facts in SQL.

## 13. "What would you change at 50,000 events/second?"

The local design is correctness-oriented and row-write heavy. At 50k events/s x 5 upserts, it would create 250k window updates/s; adding Kafka brokers alone will not fix the bottleneck. Move to managed Kafka with more partitions, Flink partitioned event-time windows, checkpointed state, batched inserts to ClickHouse, immutable S3 archive and a replay/reconciliation pipeline. Benchmark instead of asserting an arbitrary broker count is sufficient.

## 14. "What did you test and what didn't you test?"

Unit tests verify filtering, identity, unknown payment fallback, window boundaries and late-arrival logic; static tests verify configuration, Grafana JSON and SQL requirements. A genuine integration test needs Docker/PostgreSQL/Kafka on the demonstration device, real January/February Parquet downloads, and recorded runtime counts. The repo does **not** claim a 50k/s load test.

## Practice mini-quiz

1. Why is `source_row_number` assigned *before* `df.loc[mask]`?
2. What happens to a retry if the first run committed 8,000 records and failed on the next 2,000?
3. What is the difference between `fare_amount` and `total_amount`?
4. Why do you store pickup times as naive timestamps but simulated stream event times in UTC?
5. Why does an out-of-order event 35 seconds behind the watermark still update five windows?
6. What causes Kafka lag to rise, and what could you learn from it?
7. Why doesn't a successful Kafka ACK alone guarantee an event reached PostgreSQL?
8. Why can't we claim end-to-end exactly-once semantics from `ON CONFLICT` alone?
9. How does RF3 + ISR2 help and what failure case still matters?
10. How would you explain the business limitation of excluding refunds in the dashboard?

Work through each question aloud with the actual file open, not memorized slogans.
