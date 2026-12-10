# Local Operations Runbook

## Health checks

```bash
docker compose ps
docker compose exec -T db pg_isready -U taxi -d taxi
.venv/bin/python -m taxi_pipeline.cli validate
curl -fsS http://localhost:9308/metrics | head
curl -fsS http://localhost:8000/metrics | head
curl -fsS http://localhost:9090/-/healthy
```

A missing consumer/producer metrics endpoint is expected until its Python process is started. The default Prometheus alert for a consumer down is only meaningful while a streaming demo is supposed to be active.

## If a Kafka broker fails to boot

Inspect: `docker compose logs --tail 150 kafka1 kafka2 kafka3`. Confirm Docker memory, advertised listeners and unique node IDs. Apache Kafka 3.9.1 KRaft uses three combined nodes in this demo. If an old cluster has incompatible metadata and this is **truly disposable local data**, `docker compose --profile streaming down`, then restart; do not wipe persistent PostgreSQL volumes without backups. Do not run `down -v` casually: it deletes the warehouse database.

## Topic doesn't exist

Start all 3 brokers, then execute `.venv/bin/python -m streaming.create_topic` until topics are created. The command creates `taxi-trips-stream` with 6 partitions / RF3 and `taxi-trips-dlq` with 3 partitions / RF3. The admin may need a few seconds after container startup for quorum/metadata readiness.

## Invalid source data or changed columns

`clean_batch` explicitly rejects missing required columns with an error listing their names. Review `etl.pipeline_runs` and `etl.rejection_summary` for the failed run. Quarantine changed source files and map the new schema; do not blindly edit the input to make the tests pass. `setup.sh` downloads two 2023 source months to avoid mixing older and newer schemas during the demo.

## Re-run and recovery

Batch ETL: rerun `.venv/bin/python -m taxi_pipeline.cli batch`. Each successful chunk is atomic, and source keys block duplicate facts. Failed audit rows remain to support troubleshooting. Stream: restart the consumer; uncommitted Kafka offsets will replay but `stream.taxi_events_raw.event_id` uniqueness prevents aggregate double counting. The persisted watermark prevents rewind of event-time high-water mark after restarting the same topic.

## Grafana shows broker count but no producer / consumer rates

Confirm Python processes are alive and reachable on 8001 and 8000. In Prometheus `/targets`, verify `taxi-producer`, `taxi-consumer`, `kafka-exporter` show UP while processes run. Host processes connect to `localhost:29092/39092/49092`; Prometheus container connects to them via `host.docker.internal`. For Linux bridge deployments, Docker's `host-gateway` alias is explicitly set in Compose. Make sure operating-system firewall rules allow the metrics scrape.

## Data discrepancies / late events

```sql
SELECT COUNT(*) AS raw_events,
       COUNT(*) FILTER (WHERE is_late) AS late_events
FROM stream.taxi_events_raw;

SELECT window_start, pickup_zone_id, trip_count, total_revenue
FROM stream.taxi_window_agg ORDER BY window_start DESC LIMIT 20;

SELECT source_month, status, extracted_rows, valid_rows, rejected_rows, inserted_rows
FROM etl.pipeline_runs ORDER BY run_id DESC LIMIT 8;
```

Overlapping windows count the same event in multiple windows. `extracted_rows = valid_rows + rejected_rows` must hold for completed ETL runs. `inserted_rows <= valid_rows` because existing keys are skipped during reruns.

## Security caveats

All default credentials are examples. Change and keep `.env` untracked. The demo intentionally uses PLAINTEXT inside localhost/Docker. For production: TLS Kafka listeners, ACLs, IAM, secrets manager, data governance, least privilege, audit logs, encrypted volumes, backups and DR drills. The local Grafana password is not secure for internet exposure.
