"""Prefect 3 orchestration: observable tasks, retries and failure hooks."""
from __future__ import annotations

import time
from collections import Counter

from prefect import flow, task

from taxi_pipeline.cleaning import clean_batch
from taxi_pipeline.db import (
    bulk_load,
    create_run,
    enrich_zones,
    finish_run,
    initialize_schema,
)
from taxi_pipeline.logging_utils import get_logger
from taxi_pipeline.source import iter_month_batches

logger = get_logger(__name__)


def report_failure(flow_obj, flow_run, state):
    """Prefect failure hook; Prefect also records the failed run state in its UI."""
    logger.error(
        "prefect_flow_failed name=%s flow_run_id=%s state=%s",
        getattr(flow_obj, "name", "unknown"),
        getattr(flow_run, "id", "unknown"),
        state,
    )


@task(name="Initialize dimensional schema", retries=1, retry_delay_seconds=5)
def initialize_task():
    initialize_schema()
    enrich_zones()


@task(name="Extract-clean-load monthly TLC parquet", retries=1, retry_delay_seconds=10)
def ingest_month_task(month: str, sample_rows: int | None = None) -> dict:
    started = time.monotonic()
    extracted = valid = inserted = 0
    reasons: Counter[str] = Counter()
    run_id = create_run(month)
    logger.info("etl_started", extra={"month": month, "run_id": run_id})
    try:
        for frame, offset in iter_month_batches(month, sample_rows=sample_rows):
            cleaned, rejected = clean_batch(frame, source_month=month, row_offset=offset)
            extracted += len(frame)
            valid += len(cleaned)
            reasons.update(rejected)
            inserted += bulk_load(cleaned)
            logger.info(
                "etl_batch_complete",
                extra={"month": month, "run_id": run_id, "rows": len(frame),
                       "inserted": inserted},
            )
        if extracted == 0:
            raise ValueError(f"No records in input month {month}")
        if sum(reasons.values()) != extracted - valid:
            raise AssertionError("Rejection counts do not reconcile")
        finish_run(run_id, "SUCCEEDED", extracted, valid, inserted, reasons)
        elapsed = round(time.monotonic() - started, 2)
        logger.info(
            "etl_succeeded",
            extra={"month": month, "run_id": run_id, "rows": extracted,
                   "inserted": inserted, "duration_s": elapsed},
        )
        return {"month": month, "run_id": run_id, "extracted": extracted,
                "valid": valid, "rejected": extracted - valid, "inserted": inserted,
                "duration_seconds": elapsed}
    except Exception as exc:
        logger.exception("etl_failed month=%s run_id=%s", month, run_id)
        finish_run(run_id, "FAILED", extracted, valid, inserted, reasons, str(exc)[:2000])
        raise


@flow(name="NYC Yellow Taxi | Batch Star-Schema ETL", on_failure=[report_failure])
def taxi_batch_flow(
    months: list[str] | None = None, sample_rows: int | None = None
) -> list[dict]:
    """Sequence months for predictable laptop resource usage and demo reproducibility."""
    initialize_task()
    selected = months if months is not None else ["2023-01", "2023-02"]
    results = []
    for month in selected:
        results.append(ingest_month_task(month, sample_rows))
    return results
