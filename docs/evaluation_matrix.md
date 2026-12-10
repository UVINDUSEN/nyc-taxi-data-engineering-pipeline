# Assessment Requirements | Evidence Matrix

This matrix follows the two assignments and evaluation criteria in the provided three-page assessment document. A file's existence is not proof of successful runtime behavior: use the demo instructions to create actual evidence.

| Requested feature | Implementation | How to demonstrate |
|---|---|---|
| **A1 / 1: Bash setup** | `setup.sh` | Show virtual environment, `pip` installation, healthy PostgreSQL container |
| **A1 / 1: Download >=2 months** | `scripts/download_data.sh` | `ls -lh data/yellow_tripdata_2023-0{1,2}.parquet` |
| **A1 / 2: Star schema / >=3 dimensions** | `sql/schema.sql`: fact + date, hour, zone, payment dimensions | Walk through foreign keys and `docs/architecture.md` diagram |
| **A1 / 3: Python clean / transform / load** | `taxi_pipeline/cleaning.py`, `source.py`, `db.py` | Review DQ policies and chunked bulk COPY; show QA results |
| **A1 / 3: Modern orchestration** | Prefect `@flow`, `@task`, retries in `flow.py` | Open Prefect UI or show flow execution trace |
| **A1 / 4: Structured logging** | JSON logs in `logging_utils.py`, `etl.pipeline_runs` + `rejection_summary` | Show row counts, start/end times, failures and rejection counts |
| **A1 / 4: Failure handling** | Task retries + Prefect failure hook + rollback, explicit failed-run state | Walk through `try/except`, show an intentional failed input test (not on final full warehouse) |
| **A1 / 5: Average fare/mile** | `sql/metrics.sql`, Streamlit KPI | Explain weighted ratio of sums |
| **A1 / 5: Peak hours** | `sql/metrics.sql`, Streamlit bar chart | Show local pickup hour grouping |
| **A1 / 5: Revenue by payment type** | `sql/metrics.sql`, Streamlit bar chart | Explain TLC `total_amount` and excluded cash tips |
| **A1 / 5: Single-page dashboard** | `dashboard/app.py` | Run Streamlit and filter months |
| **A2 / 1: Three brokers** | `docker-compose.yml`: Kafka 1, 2, 3 in KRaft combined mode | `docker compose ps`, topic metadata, broker count = 3 |
| **A2 / 1: Multi-partition topic** | `streaming/create_topic.py`: 6 partitions RF=3 | `kafka-topics.sh --describe` or Python admin |
| **A2 / 2: 10–50 events/sec producer** | `streaming/producer.py`, rate limit and broker ACK | Run `--rate 20 --max-events 5000`, review exporter throughput |
| **A2 / 3: Consume & raw table** | `streaming/consumer.py`, `stream.taxi_events_raw` | Show raw count and sample event IDs |
| **A2 / 3: Sliding-window aggregation** | `streaming/windows.py`, `stream.taxi_window_agg` | Inspect 5-minute windows with 1-minute slide and zone key |
| **A2 / 3: Upserting aggregations** | Atomic `INSERT ... ON CONFLICT DO UPDATE` | Explain replay safety and manual Kafka commit |
| **A2 / 4: Prometheus metrics** | `monitoring/prometheus.yml`, Python `prometheus_client` | Open `/targets`, metrics endpoints |
| **A2 / 4: Grafana dashboard** | Auto-provisioned `monitoring/grafana/...` | Show Kafka broker count, lag, throughput, errors |
| **A2 / 5: Production architecture** | `docs/production_design.md` | Explain throughput sizing, Flink, RF3, cloud design |
| **A2 evaluation: Out of order** | Simulated jitter, persisted watermark + 120 s lateness | Inject late events every 100; show raw `is_late` |
| **A2 evaluation: Backpressure** | `max_poll_records=100`, consumer lag, failure-safe retry | Explain buffering in Kafka and scaling plan |

## Extra differentiators (not mandatory)

- Deterministic source-level rerun identity; no accidental collapse of genuinely duplicate-looking rides.
- Bounded Parquet batch reads and PostgreSQL bulk COPY rather than huge in-memory dataframes.
- First-failure data-quality reason codes reconciled to extracted and valid rows.
- DB transaction before Kafka offset commit (effectively-once DB effects).
- Dead-letter Kafka topic for malformed JSON/events, with acknowledged DLQ writes.
- Manual production sizing estimate and a realistic plan to validate 50,000 events/s.
- Static and unit tests, idempotency and lateness exercises, reproducible synthetic fallback.

## High-scoring demonstration evidence to collect locally

Capture a **real screenshot** of the completed Streamlit dashboard, actual Prefect flow statuses, Grafana broker/throughput/lag panels during active traffic, an SQL query listing both loaded months, and `pytest` results. Do not create fabricated screenshots. Keep a short terminal recording of first run + rerun with zero newly inserted duplicates if permitted.
