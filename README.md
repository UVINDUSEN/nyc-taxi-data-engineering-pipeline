# NYC Yellow Taxi | End-to-End Data Engineering Assessment

**Two integrated assignments · Batch ETL + Streaming · Python + SQL + Kafka · Local-first**

A practical, explainable data engineering solution built around the public [NYC Taxi & Limousine Commission Yellow Taxi Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). The project deliberately separates analytical warehouse processing from simulated live-event processing. It implements a local setup, repeatable loads, an inspectable star schema, a one-page business dashboard, a three-broker Kafka cluster, observable stream processing, and a cloud scaling proposal.

> **Validation status:** Python unit/static checks have passed. PostgreSQL/Docker/Kafka integration requires running on a machine with Docker; do not present it as tested until you execute the steps below. All passwords and unencrypted listeners in this repo are **local-demo-only**.

## 1. Quick start

**Prerequisites:** macOS/Linux with Bash, Python 3.10+, Docker Desktop/Engine with Compose v2, curl; free disk space for two monthly Parquet files. Budget roughly 8 GB RAM for the full three-broker + observability demonstration. For limited hardware, run the components separately, as the assessment allows.

```bash
# Clone or unzip into a working directory; open a terminal in the project root.
bash setup.sh                              # venv, pip, PostgreSQL, two NYC Parquet months, zone lookup
. .venv/bin/activate
python -m taxi_pipeline.cli batch --sample-rows 20000  # first fast demo of both months
python -m taxi_pipeline.cli validate
streamlit run dashboard/app.py             # http://localhost:8501
```

Then rerun on **all actual records** (the database will not duplicate rows already loaded):

```bash
python -m taxi_pipeline.cli batch
python -m taxi_pipeline.cli validate
```

The full 2023-01/02 load may take substantially longer depending on your laptop. To test without downloading the official data:

```bash
bash setup.sh --no-download
python scripts/make_sample_data.py --rows-per-month 2000
python -m taxi_pipeline.cli batch
```

Synthetic data is explicitly **demo fallback only**, not a substitute for official data in the final presentation unless the source was unavailable. The source files are excluded from Git to keep the repo small.

### Optional: Prefect dashboard and automated scheduling

The `@flow` and `@task` decorators in `taxi_pipeline/flow.py` provide retries, state tracking, and failure hooks. To view persistent local runs:

```bash
# Terminal A
.venv/bin/prefect server start                # http://localhost:4200

# Terminal B
export PREFECT_API_URL=http://127.0.0.1:4200/api
.venv/bin/python -m taxi_pipeline.cli batch --sample-rows 5000

# Optional: weekly scheduled deployment (leave process running)
.venv/bin/python -m taxi_pipeline.schedule
```

For a laptop without a long-lived Prefect server, direct execution of the decorated flow works with Prefect's local runtime.

## 2. Streaming demonstration (Assignment 2)

Once Assignment 1 works and both monthly files are present:

```bash
# Start 3 KRaft brokers, PostgreSQL, Kafka exporter, Prometheus, Grafana
docker compose --profile streaming up -d

# Wait for all brokers to be ready, then create RF=3 topics
.venv/bin/python -m streaming.create_topic

# Terminal A: consumer persists raw events and sliding-window aggregates
.venv/bin/python -m streaming.consumer

# Terminal B: producer replays real taxi records at 20 events/second
.venv/bin/python -m streaming.producer --rate 20 --max-events 5000
```

Open:

| UI / endpoint | Local address | Purpose |
| --- | --- | --- |
| Streamlit | `http://localhost:8501` | Batch business dashboard + recent streaming windows |
| Grafana | `http://localhost:3000` | Pre-provisioned Kafka health, lag, throughput, late/error panels |
| Prometheus | `http://localhost:9090` | Metrics and alert-rule evaluation |
| Kafka exporter | `http://localhost:9308/metrics` | Broker/partition/consumer-group metrics |
| Producer metrics | `http://localhost:8001/metrics` | Acked events, send errors |
| Consumer metrics | `http://localhost:8000/metrics` | Stored events, duplicates, late events, processing delays |
| Prefect (optional) | `http://localhost:4200` | Flow runs / retries / statuses |

Grafana development credentials: `admin` / `admin_dev_only`. The ports are bound to your local interface in Docker Compose. Replace credentials and enable TLS/authentication in production.

**Demo scenarios:** Run `producer` once, rerun with exactly the same data, then query the raw count: duplicate event IDs should *not* increase row counts or aggregation totals. Default producer also injects deliberately late events (every 100th message) to demonstrate watermark handling; these are stored in the raw table with `is_late=true` but excluded from the window aggregation.

```bash
# Optional direct PostgreSQL checks
docker compose exec -T db psql -U taxi -d taxi -c "SELECT source_month, count(*) FROM mart.fact_taxi_trips GROUP BY 1 ORDER BY 1"
docker compose exec -T db psql -U taxi -d taxi -c "SELECT count(*), count(*) FILTER (WHERE is_late) FROM stream.taxi_events_raw"
docker compose exec -T db psql -U taxi -d taxi -c "SELECT * FROM stream.taxi_window_agg ORDER BY window_start DESC LIMIT 10"
```

**Stop without deleting your warehouse data:** `docker compose --profile streaming down`.

## 3. Architecture

```mermaid
flowchart TB
    TLC["NYC TLC Parquet: Jan + Feb 2023"] --> DL["Bash downloader / local data files"]
    DL --> P["Prefect 3 batch ETL"]
    P --> CLEAN["Python vectorized DQ + rejection summary"]
    CLEAN --> COPY["PostgreSQL COPY -> staging / transactional MERGE"]
    COPY --> STAR["PostgreSQL mart: Fact taxi trips + 4 Dimensions"]
    STAR --> BI["Streamlit: fare/mile, peak hour, payment revenue"]
    DL --> PROD["Python Kafka replay producer: 10-50 events/s"]
    PROD --> KAFKA["Kafka KRaft: 3 brokers / 6 partitions / RF=3"]
    KAFKA --> CON["Python consumer: validate, de-dupe, event-time windows"]
    CON --> RAW["PostgreSQL: raw stream events"]
    CON --> AGG["PostgreSQL: 5m sliding aggregate; 1m slide"]
    AGG --> BI
    KAFKA --> EXP["Kafka Exporter"]
    PROD --> MET["Python Prometheus metrics"]
    CON --> MET
    EXP --> PROM["Prometheus + alert rules"]
    MET --> PROM
    PROM --> GRAF["Grafana auto-provisioned dashboard"]
```

For the detailed star schema, KRaft replication, offset semantics, watermark policy, and production architecture, see [architecture](docs/architecture.md) and [cloud scaling plan](docs/production_design.md).

### Production extension (50,000 events/second)

```mermaid
flowchart LR
    API["Event API / upstream producers"] --> MSK["Managed multi-AZ Kafka: 120+ initial partitions, RF3"]
    MSK --> FLINK["Flink: checkpointed event-time windows + watermark"]
    FLINK --> CH["ClickHouse OLAP: batched serving inserts"]
    FLINK --> LAKE["Object storage: immutable Parquet/Iceberg archive"]
    LAKE --> BACKFILL["Orchestrated replay / corrections"]
    BACKFILL --> CH
    MSK --> OBS["Metrics / tracing / SLO alerts"]
    FLINK --> OBS
```

At a stated assumption of 500 bytes/event, 50,000 events/s means **4.32 billion events/day**, roughly **2.16 TB raw/day** (before replication/compression), or **6.48 TB/day at RF3 before overhead**. The local 5x per-message PostgreSQL upserts are **not suitable** at this scale; cloud deployment needs partitioned stateful windows, durable raw archive, batched OLAP writes, dedicated Kafka controllers, autoscaling, IAM/TLS and measured load tests. These are architecture estimates and goals—not throughput figures verified in this repository.


### Star schema: one row = one *accepted* TLC source trip

| Table | Grain / role |
| --- | --- |
| `mart.fact_taxi_trips` | Each accepted record by `(source_month, source_row_number)` |
| `mart.dim_date` | One unique pickup calendar day (`YYYYMMDD` surrogate code) |
| `mart.dim_hour` | 24 pickup hour records, with day part |
| `mart.dim_zone` | Each official taxi zone; used in two roles, pickup and drop-off |
| `mart.dim_payment` | Official TLC payment categories 0-6 |
| `etl.pipeline_runs` | Each month processing attempt with status, times, and row counts |
| `etl.rejection_summary` | One row per reason / ETL execution |
| `stream.taxi_events_raw` | One accepted unique stream event, including late records |
| `stream.taxi_window_agg` | Window start × pickup zone (5-minute window, every 1 minute) |

**Idempotency:** The public TLC input has no stable trip ID. A business-field hash would incorrectly collapse two distinct-but-identical rides. The source month + original zero-based Parquet row position is stable for an unchanged source file and allows rerunning the *same file* without duplicated fact rows. If the upstream file is modified or reordered, source position is no longer a reliable identity; production ingestion must version the file/checksum before replay.

### Business metric definitions

| KPI | Definition |
| --- | --- |
| Weighted fare/mile | `SUM(fare_amount) / NULLIF(SUM(trip_distance_miles), 0)` on accepted trips |
| Peak ride hours | `COUNT(*)` per **New York local pickup hour** |
| Payment revenue | `SUM(total_amount)` grouped by TLC payment type |

Use `sql/metrics.sql` to demonstrate the three required SQL questions. `total_amount` is TLC's reported total; **cash tips are not captured** by that field. The cleaning rules remove negative/refund records for the nonnegative analytics view. This is a documented assumption, not a claim all removed records are erroneous.

### Data-quality policies (deliberate, explainable assumptions)

- Pickup timestamps must fall in the source file's month; invalid or missing pickup/dropoff times are rejected.
- Trip duration must be `(0, 720]` minutes, distance `(0, 100]` miles, fare in `[0, 2000]` USD, total amount `[0, 5000]` USD.
- Pickup and dropoff zone IDs must be integer IDs `1..265`; unknown payment types are mapped to the official `Unknown` code `5`.
- Missing/implausible passenger or vendor values become `NULL`. Rejection reasons are **exclusive**; each rejected input row counts once.
- Original TLC times are local wall times with no timezone. Simulated Kafka `event_time` is aware UTC, and `source_pickup_datetime` remains unchanged.

## 4. Directory guide

```text
setup.sh                  Creates venv, installs deps, runs DB, downloads data
scripts/download_data.sh Download official 2023-01/02 Parquet + zone lookup
scripts/make_sample_data.py  Explicitly labeled synthetic fallback
sql/schema.sql           Star schema + batch audits + stream tables
sql/metrics.sql          Three mandatory business metrics + QA examples
taxi_pipeline/cleaning.py Vectorized validation, normalized output, replay envelope
taxi_pipeline/source.py  Bounded-memory Parquet batch iterator
taxi_pipeline/db.py      Bulk COPY and transactional dimensional merges
taxi_pipeline/flow.py    Prefect orchestration, retries, structured logs
taxi_pipeline/cli.py     Batch, DB initialization, business QA CLI
dashboard/app.py         Single-page Streamlit dashboard
streaming/create_topic.py  Three-replica topics, multi-partition stream
streaming/producer.py    Rate-limited real-data replay + disorder injection
streaming/consumer.py    Kafka ingest, watermark, DB idempotency, DLQ
streaming/windows.py     Pure 5-minute sliding-window logic
docker-compose.yml       PostgreSQL + three Kafka brokers + monitoring
monitoring/              Prometheus, alerts, Grafana provisioning & panels
tests/                   Offline cleaning/window/infra contract tests
.github/workflows/ci.yml  GitHub Actions: Python 3.11/3.12 unit and static checks
docs/                    Architecture, cloud sizing, demo, Q&A, runbook
```

## 5. Verification and failure handling

```bash
.venv/bin/python -m pytest -q
.venv/bin/python scripts/check_submission.py
.venv/bin/python -m taxi_pipeline.cli validate

docker compose ps
docker compose logs --tail=80 kafka1 kafka2 kafka3
```

`validate` must report `checks_pass: true`, at least 2 loaded months and 0 duplicate source keys. The first two commands are fully offline; end-to-end verification requires the database/Kafka containers to be running.

**Why this is not "exactly once Kafka"**: Kafka is read at least once (offset commits occur after DB transactions). PostgreSQL uses event IDs and atomic transaction boundaries to make the final stored state idempotent under message redelivery. That is an *effectively-once database effect* under the documented identity assumption, **not** a universal Kafka exactly-once guarantee.

## 6. Assessment documentation

- [Assessment requirement → implementation → evidence matrix](docs/evaluation_matrix.md)
- [5- to 8-minute live demonstration script](docs/demo_script.md)
- [Random-code-question study guide](docs/code_walkthrough.md)
- [Architecture and data-model decisions](docs/architecture.md)
- [50,000 events/second cloud design](docs/production_design.md)
- [Operational runbook and troubleshooting](docs/runbook.md)
- [Validation scope and honest submission checklist](docs/validation_status.md)

### Official background sources

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [NYC TLC Yellow Taxi Data Dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
- [Apache Kafka official Docker image](https://hub.docker.com/r/apache/kafka/)
- [Apache Kafka example: three-broker KRaft Docker Compose](https://github.com/apache/kafka/blob/trunk/docker/examples/docker-compose-files/cluster/combined/plaintext/docker-compose.yml)
- [Prefect 3 documentation](https://docs.prefect.io/v3/get-started)
- [Kafka Exporter documentation](https://github.com/danielqsj/kafka_exporter)

**License note:** NYC TLC public records are not included inside this submission. Download them from the official source, and follow NYC Open Data terms. This is an educational local demo, not a production deployment.
