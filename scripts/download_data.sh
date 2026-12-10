#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data

for month in 2023-01 2023-02; do
  target="data/yellow_tripdata_${month}.parquet"
  url="https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_${month}.parquet"
  if [[ -s "$target" ]]; then
    echo "Already present: $target"
  else
    echo "Downloading NYC Yellow Taxi ${month}..."
    curl --fail --location --retry 4 --retry-delay 2 --continue-at - \
      --output "${target}.part" "$url"
    mv "${target}.part" "$target"
  fi
done

if [[ ! -s data/taxi_zone_lookup.csv ]]; then
  curl --fail --location --retry 3 \
    --output data/taxi_zone_lookup.csv \
    https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv \
    || echo "WARNING: zone lookup unavailable. Trips will still load with Unknown zone labels."
fi
