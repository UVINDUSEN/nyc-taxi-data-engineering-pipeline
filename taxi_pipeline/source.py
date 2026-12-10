"""Memory-bounded, deterministic reads of local monthly NYC TLC Parquet files."""
from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

import pandas as pd

from taxi_pipeline.cleaning import INPUT_COLUMNS
from taxi_pipeline.config import DATA_DIR


def parquet_path(month: str) -> Path:
    if not re.fullmatch(r"20\d{2}-(0[1-9]|1[0-2])", month):
        raise ValueError(f"Invalid YYYY-MM month: {month!r}")
    return DATA_DIR / f"yellow_tripdata_{month}.parquet"


def iter_month_batches(
    month: str, batch_size: int = 20_000, sample_rows: int | None = None
) -> Iterator[tuple[pd.DataFrame, int]]:
    """Yield raw slices plus their absolute parquet row offsets (no eager full-month read)."""
    import pyarrow.parquet as pq  # dependency required for real / synthetic Parquet input

    path = parquet_path(month)
    if not path.is_file():
        raise FileNotFoundError(f"Missing {path}; run bash setup.sh or generate sample data")
    if batch_size < 1 or (sample_rows is not None and sample_rows < 1):
        raise ValueError("batch_size and sample_rows must be positive")
    parquet = pq.ParquetFile(path)
    missing = sorted(set(INPUT_COLUMNS) - set(parquet.schema_arrow.names))
    if missing:
        raise ValueError(f"Missing columns in {path.name}: {missing}")

    offset = 0
    for batch in parquet.iter_batches(batch_size=batch_size, columns=INPUT_COLUMNS):
        frame = batch.to_pandas()
        if sample_rows is not None:
            remaining = sample_rows - offset
            if remaining <= 0:
                break
            frame = frame.iloc[:remaining].copy()
        if not frame.empty:
            yield frame, offset
            offset += len(frame)
        if sample_rows is not None and offset >= sample_rows:
            break
