"""Central, environment-driven configuration for both assessments."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", override=False)
DATA_DIR = Path(os.getenv("TAXI_DATA_DIR", str(ROOT / "data")))
DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://taxi:taxi_dev_only@localhost:5433/taxi"
)
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:29092,localhost:39092,localhost:49092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "taxi-trips-stream")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "taxi-aggregation-v1")
MONTHS = ("2023-01", "2023-02")
