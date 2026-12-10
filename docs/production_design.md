# Production Architecture: Scale to 50,000 Events/Second

**Design target:** 50,000 taxi ride events per second sustained with acceptable freshness (goal: p95 end-to-end processing latency under 10 seconds during normal operation), low data loss, replayability, monitored SLAs, and controlled costs. These are **proposed targets, not benchmarked results**.

## 1. Workload sizing and assumptions

Suppose each serialized record averages **500 bytes** before compression. At 50,000/s:

- Messages/day: `50,000 × 86,400 = 4.32 billion` events.
- Uncompressed input payload/day: `50,000 × 500 × 86,400 = 2.16 TB/day`.
- Kafka three-replica uncompressed equivalent: `~6.48 TB/day` across broker storage per day of retention, excluding index/overhead and any compression gains.
- Seven days of raw three-replica retention: `~45.36 TB` before compression, compaction, and overhead. Plan at least 30% disk headroom and measure actual compressibility. Do not claim these are exact infrastructure numbers without load tests.

The local PostgreSQL pipeline performs one raw transaction + 5 window upserts per event; 50k events/s would mean **250,000 window mutations/s**, before raw writes. That is why the production implementation must be redesigned rather than just increasing the laptop broker count.

## 2. Cloud reference design: AWS example

```mermaid
flowchart LR
    SDK["Taxi providers / upstream API"] --> ING["Ingestion service / schema validation"]
    ING --> MSK["Amazon MSK Kafka: RF=3, 120+ partitions"]
    MSK --> FLINK["Amazon Managed Service for Apache Flink: event-time windows, checkpoints"]
    FLINK --> S3["S3 bronze raw + curated Parquet; immutable + Iceberg"]
    FLINK --> CH["ClickHouse Cloud / scalable analytical OLAP: batched events + aggregates"]
    MSK --> DLQ["Replicated dead-letter topic"]
    CH --> API["Analytics API / Superset dashboard"]
    S3 --> BATCH["Airflow/Prefect correction + backfill jobs"]
    BATCH --> CH
    MSK --> OBS["Prometheus-compatible metrics / Grafana / alerts"]
    FLINK --> OBS
    CH --> OBS
```

Equivalent managed service combinations on GCP or Azure are feasible, but product and cost assumptions should be benchmarked for the chosen cloud provider.

### Kafka design

- Start with **120 partitions**: at steady state `50,000/120 ≈ 417 events/s/partition`. This is a starting hypothesis, **not** proof of sufficient capacity. Test 120/240 partitions against message sizes, broker CPU, network, segment IO and producer concurrency.
- Replication factor 3, `min.insync.replicas=2`, producer `acks=all`, idempotent producer enabled in production, compression (zstd or lz4 where supported), producer batching, retry/backoff, and quotas.
- At least three dedicated controllers and independently scaled brokers across availability zones, with rack awareness. KRaft combined mode remains demo-only.
- Partition by business key when per-zone ordering matters; if very hot zones create skew, use salted keys for ingress, then repartition by zone inside Flink before stateful aggregation.
- Monitor partition leadership, under-replicated partitions, ISR shrinkage, request latency, disk headroom, consumer lag and DLQ rate.

### Stream computation

- Use Apache Flink event time and per-partition watermarks with **2-minute allowed lateness** initially, validated against observed input skew. Use checkpointed RocksDB/disaggregated state backend, exactly-once checkpointing to Kafka-compatible sinks where available.
- Window aggregation: event-time sliding 5-minute windows with 1-minute slide, grouped by zone. Define late-event policy: corrections/retractions for late-but-allowed data, durable side output beyond the cutoff, and nightly reconciliation from raw S3 data.
- Backpressure: Flink monitors input queues, processing time, checkpoint duration and sink throughput. Scale parallelism and sink capacity; do not simply extend Kafka poll size or drop messages.
- Evolve event contracts using an Avro/Protobuf schema registry and compatibility rules; enforce `event_id` globally and track source file version/ingestion identity.

### Data serving, security, governance

- Land immutable raw events to S3 with date partitions, Parquet/Apache Iceberg table format, lifecycle policy, and catalog lineage. Optionally serve warehouse models through Snowflake, Redshift, or a Trino/Iceberg query layer.
- Use ClickHouse (or another scale-tested OLAP store) for event exploration and high-cardinality aggregations, with asynchronous batched inserts/upserts and TTL/partition management.
- Separate private subnets, TLS in transit, cloud KMS encryption, IAM least privilege, secrets manager, audit logs, PII review, consumer ACLs and retention policies.

## 3. Reliability / DR

- Handle at-least-once delivery through idempotency keys, transactional/upsert sinks, Flink checkpointing and replayable Kafka retention.
- Run across three availability zones; test loss of one broker/AZ, leader re-election, consumer restarts, dropped packets, stalled downstream sinks and DLQ replay.
- Document RPO/RTO targets with stakeholders; use S3 immutable archive for long-term replay and cross-region replication when business requirements justify it.
- Set automated alerting for broker availability <3, under-replicated partitions, consumer lag > SLA, failed checkpoints, DLQ growth, p95 end-to-end latency, streaming freshness and business reconciliation mismatches.

## 4. Verification plan before claiming 50k/s

1. Generate load with realistic key skew, event sizes, out-of-order records, duplicates and burst multipliers (2x peak).
2. Step test from 5k -> 10k -> 25k -> **50k sustained** -> 100k burst, capture infrastructure telemetry and p95/p99 latency.
3. Fault inject one broker down; ensure successful production remains possible with `acks=all` and ISR >=2.
4. Pause consumer for 10 minutes; confirm Kafka buffers safely, lag is visible, autoscaling catches up, data quality remains correct.
5. Compare sampled raw input event IDs to S3 landed rows and OLAP totals; verify reconciliation across backfills.
6. Cost the measured run by broker, AZ network, object storage, stream processors and OLAP query storage; optimize only after baselining.

**Interview closing sentence:** "The local solution proves the core correctness contracts at assessment-scale. For 50k events/sec I would preserve the contracts but replace single-row DB windows with partitioned Flink state, buffered/batched OLAP sinks, and durable raw archive, then substantiate capacity with load tests." 
