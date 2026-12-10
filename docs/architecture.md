# Technical Architecture and Design Decisions

## Batch warehouse / Assignment 1

**Grain:** one valid TLC source row. A trip fact has a surrogate `trip_id` but derives rerun safety from `(source_month, source_row_number)`. The two dimensions used as role-playing dimensions are pickup and dropoff zones, both foreign keys into `dim_zone`. Date and hour dimensions model analytical calendar/hour slicing. Payment code has a separate small enumerated dimension to avoid embedding display labels in millions of facts.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_TAXI_TRIPS : pickup_date_key
    DIM_HOUR ||--o{ FACT_TAXI_TRIPS : pickup_hour_key
    DIM_ZONE ||--o{ FACT_TAXI_TRIPS : pickup_zone_id
    DIM_ZONE ||--o{ FACT_TAXI_TRIPS : dropoff_zone_id
    DIM_PAYMENT ||--o{ FACT_TAXI_TRIPS : payment_type
    DIM_DATE {
        int date_key PK
        date calendar_date
        int day_of_week
    }
    DIM_HOUR {
        int hour_key PK
        string day_part
    }
    DIM_ZONE {
        int zone_id PK
        string borough
        string zone_name
    }
    DIM_PAYMENT {
        int payment_type PK
        string payment_name
    }
    FACT_TAXI_TRIPS {
        bigint trip_id PK
        string source_month
        bigint source_row_number
        decimal fare_amount
        decimal total_amount
        decimal trip_distance_miles
    }
```

### Why PostgreSQL + batch COPY?

The assignment explicitly permits PostgreSQL. COPY can load tens of thousands of rows from an in-memory CSV buffer in one operation; this is more efficient than a Python `INSERT` per ride. Each batch uses a transaction: 1) temporary stage, 2) merge dates, 3) merge zones, 4) insert facts using conflict-safe source keys. The temporary stage drops at commit. On failure, that batch rolls back atomically; earlier successful batches are safe to replay. Python iterates Arrow record batches, so RAM usage is bounded instead of reading millions of records eagerly.

Data-quality outcomes are recorded in `etl.pipeline_runs` plus `etl.rejection_summary`, with one independent audit row per attempt. There is no hidden deletion of rejected source data from disk.

## Kafka streaming / Assignment 2

**Three nodes:** three KRaft combined broker/controller nodes (`kafka1..3`), six partitions on `taxi-trips-stream` with replication factor 3, `min.insync.replicas=2`, producer `acks=all`. Controller quorum voters are statically configured for local reproducibility. Combined controllers are for the demo only; production separates controllers and brokers.

**Why event-time replay uses a new timestamp:** NYC source files are historical (2023). A dashboard showing five-minute windows from 2023 would be unusable as a *live* demonstration. The producer attaches `event_time = now in UTC minus jitter` and separately includes `source_pickup_datetime` as unmodified NYC local time. That makes the simulated stream both useful and traceable. The producer deliberately injects old events to exercise out-of-order and late-arrival behavior. This choice must be disclosed in the demo.

**Window semantics:** 5-minute duration, 1-minute slide. Each accepted on-time event updates exactly five overlapping windows, keyed by `(window_start, pickup_zone_id)`; e.g. a 10:07:35 event belongs to starts 10:07, 10:06, 10:05, 10:04, 10:03. The local watermark is the maximum event-time observed over the topic, stored in PostgreSQL, minus 120 seconds. Events older than that are saved in the raw table with `is_late=true` but do not change aggregates; events not yet past that threshold can arrive out of order and still update their windows. The watermark row provides restart durability but becomes a throughput bottleneck at cloud scale, so it must be replaced by partitioned streaming state in production.

**Delivery semantics:** A consumer writes each raw event and all its windows in a single PostgreSQL transaction, then commits Kafka offsets after processing its poll batch. If it crashes after the DB commit but before the Kafka commit, Kafka redelivers the event; `event_id` uniqueness avoids a second aggregation. This is idempotent database behavior, not Kafka transaction-level exactly once. Invalid events go to a replicated DLQ *after* the dead-letter producer receives an acknowledgement. Database failures leave offsets uncommitted for retries.

**Backpressure:** The consumer limits each poll to 100 messages and processes transactions synchronously. This bounds the application-side work queue; if storage falls behind, Kafka consumer lag rises and is visible in Grafana. This deliberately favors correctness and auditability at 10–50 events/s. For 50k events/s, use partitioned Flink and batched writes, not one PostgreSQL transaction per record.

## Observability

Prometheus scrapes Kafka Exporter (`kafka_brokers`, `kafka_consumergroup_lag`), producer counter, consumer counter, duplicate counter, late counter, error counter, and processing-delay histogram. Provisioned Grafana panels display broker health, lag, throughput, errors and p95 delay. Alert rules flag lost broker count, consumer downtime, sustained lag and processing failures. Alert *evaluation* is implemented; actual external notification (Slack/email/PagerDuty) requires configuring an Alertmanager or Grafana contact point in the user's environment.

## Explicit limitations

1. This local demo uses plaintext listeners and test credentials, and must not be publicly exposed.
2. Source row position identity changes if TLC republishes or reorders the file; use immutable source versions/manifests and lineage in production.
3. One globally serialized watermark row and row-by-row DB updates cannot handle 50k/s.
4. The input data has no true ride event-time semantics for live Kafka; replay event time is simulated.
5. Late events are saved but do not retroactively correct aggregates once outside the configured lateness window. Production should retain state and publish correction events/backfills if needed.
6. The local Kafka combined-role cluster is not a recommended critical-production architecture.
