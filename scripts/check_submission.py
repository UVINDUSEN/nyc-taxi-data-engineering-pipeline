"""Checks the package independently of Docker and external data downloads."""
from __future__ import annotations

import ast
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def main():
    py_files = list(ROOT.glob("**/*.py"))
    for path in py_files:
        ast.parse(path.read_text(encoding="utf8"), filename=str(path))
    config = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    json.loads((ROOT / "monitoring/grafana/dashboards/taxi_stream.json").read_text())
    assert "db" in config["services"]
    assert all(f"kafka{i}" in config["services"] for i in range(1, 4))
    print(f"Static checks passed: {len(py_files)} Python files, Compose YAML, Grafana JSON")


if __name__ == "__main__":
    main()
