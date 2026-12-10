# Live Demonstration (5–8 Minutes)

**Before interview:** complete [README](../README.md) steps, make sure DB data and topics exist, keep three terminal tabs ready (batch, consumer, producer), open Streamlit/Grafana/Prefect if running. Verify Docker memory and disk space. Avoid downloading the entire dataset during the live demo; it should already be present.

## Minute 0–1 | State the objective and architecture

> "I built two connected data pipelines using NYC Yellow Taxi records. The batch pipeline turns the raw Parquet files into a tested star-schema warehouse for business reporting. The streaming pipeline simulates real-time taxi rides over a three-broker Kafka cluster and maintains live five-minute sliding aggregates. Both include monitoring and replay-safe database writes."

Show `README` Mermaid architecture, point to data flow from source to PostgreSQL/Grafana.

## Minute 1–2 | Batch ETL and dimensional model

Show `sql/schema.sql` and these commands:

```bash
.venv/bin/python -m taxi_pipeline.cli batch --sample-rows 3000
.venv/bin/python -m taxi_pipeline.cli validate
```

Explain: "The input is read in bounded batches, bad rows are categorized rather than silently lost, and PostgreSQL COPY loads a temporary stage. Dates/zones are merged before facts, in one DB transaction. `(source_month, source_row_number)` avoids duplicate records on reruns."

If already fully loaded, `inserted` should be 0 for the same replayed source keys. Check the result, don't assume or misstate it.

## Minute 2–3 | Dashboard and SQL

Open Streamlit (8501). Show: total valid trips, revenue, weighted fare per mile, ride counts by hour, reported revenue by payment type. Change the month filter. Explain why `SUM(fare)/SUM(miles)` is a weighted fleet KPI rather than the mean of per-ride ratios. Show the data-quality audit table.

## Minute 3–5 | Kafka and monitoring

```bash
docker compose --profile streaming ps
.venv/bin/python -m streaming.create_topic
```

Have consumer running. In a second terminal run:

```bash
.venv/bin/python -m streaming.producer --rate 20 --max-events 1200 --late-every 100
```

Show Grafana dashboard (3000), Kafka brokers count 3, producer/consumer rates, lag. Explain how `acks=all` + RF3 + min ISR2 protect broker writes, and why host consumer commits Kafka offsets *after* PostgreSQL success.

To show late record handling:

```sql
SELECT COUNT(*) AS total,
       COUNT(*) FILTER (WHERE is_late) AS outside_watermark
FROM stream.taxi_events_raw;
```

Check the result before you say any exact number. Explain the 5-minute length, 1-minute slide, and why each in-window event updates five windows.

## Minute 5–6 | Production system design

Open `docs/production_design.md`. Say:

> "At 50,000 events per second with 500-byte messages, we'd ingest about 2.16 TB of raw payload per day before replication. The laptop's per-event PostgreSQL upserts don't scale to that. In production, I'd use managed multi-AZ Kafka, 120+ partitions as a starting point, Flink event-time windows, batch ClickHouse writes, and immutable S3 raw storage with load testing and alerting."

## Final 30 seconds | Standout engineering decisions

> "My core priorities are data correctness, replayability, bounded memory, and observability. I can explain the cleaning rules and the Kafka offset/transaction ordering. I kept local engineering simple but documented exactly which parts must change before production scale."

## Backup path if laptop resources fail

The assessment explicitly permits showing services in stages when they cannot all run together. Demonstrate the batch SQL/dashboard, stop Streamlit if needed, start only Kafka and the consumer, use exporter metrics; show architecture and tests for remaining stages. Be clear what ran successfully, what did not, and what evidence is missing.
