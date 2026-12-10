# Validation Status & Submission Checklist

## Verification performed while creating this repository

- Source assessment read: two assignments, exact listed requirements.
- Python source compiled without syntax errors.
- Bash scripts passed `bash -n` syntax validation.
- Offline unit/static tests: **16 passed** at the first validation pass.
- Docker Compose YAML and Grafana dashboard JSON parsed successfully.

**Not yet executed in the author's working environment:** Docker Compose/PostgreSQL deployment, actual January/February Parquet downloads, real-data batch load, live three-broker Kafka producer/consumer, Grafana ingestion, and actual 50,000 events/s production load testing. Docker is unavailable in the authoring environment. To claim these ran, execute them on your laptop and capture genuine evidence.

## Before submitting or demoing, complete these checkpoints

- [ ] Download *both* official Jan/Feb NYC TLC Parquet files (unless explicitly demonstrating synthetic fallback).
- [ ] `bash setup.sh` completes with healthy PostgreSQL, suitable versions installed.
- [ ] Load both months and confirm `checks_pass: true` and zero duplicate source keys.
- [ ] Run ETL again, confirm no duplicate inserts for the same source file positions.
- [ ] Open Streamlit; three mandatory KPIs/charts display meaningful real-data results.
- [ ] Inspect the last ETL audit row and confirm row counts reconcile.
- [ ] Start all 3 Kafka brokers; `taxi-trips-stream` has 6 partitions and RF3.
- [ ] Start streaming consumer and producer at 20 events/s; verify new raw records and live windows.
- [ ] Confirm intentional late events are stored raw and don't aggregate.
- [ ] Confirm Prometheus `/targets` are UP and Grafana shows broker count/lag/throughput.
- [ ] Repeat a replay without duplicate aggregate increments; demonstrate recovery reasoning.
- [ ] Practice the 14 questions in `docs/code_walkthrough.md` and the 6-minute demo script.
- [ ] Create truthful screenshots/videos and attach them to your submission if permitted.
- [ ] Remove `.env`, `.venv`, large Parquet files, caches, and raw log files from any public GitHub upload (the included `.gitignore` handles most of these).

**Suggested evidence bundle after your local run:** `screenshots/01-batch-validation.png`, `02-streamlit.png`, `03-prefect.png`, `04-kafka-topics.png`, `05-grafana.png`, plus 5-minute recording. Do not fabricate or claim unseen runtime metrics.
