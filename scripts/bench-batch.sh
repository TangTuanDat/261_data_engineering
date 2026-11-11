#!/usr/bin/env bash
# Batch benchmark matrix (report result.tex): Spark + Delta against DuckDB (phương án B).
# Needs the scaled datasets: docker compose run --rm spark-batch python3 -m oulad.bench.scale
# Results: lakehouse volume, _bench/results.jsonl (one line per run).
#
#   scripts/bench-batch.sh [duckdb|spark ...]     # default: both
set -u
cd "$(dirname "$0")/.."

run() {  # engine scale cores run
  echo "== $1 scale=$2 cores=$3 run=$4 ($(date +%T))"
  docker compose run --rm -e SPARK_STALL_WATCHDOG="${SPARK_STALL_WATCHDOG:-0}" spark-batch \
    python3 -m oulad.bench.batch "$1" --scale "$2" --cores "$3" --run "$4" 2>&1 | grep -E '^\{|Error|Exception'
}

for engine in "${@:-duckdb spark}"; do
  for engine in $engine; do
    # Data size, all 16 cores; three runs at 100% (the first one starts cold).
    for scale in 10 25 50; do run "$engine" "$scale" 16 1; done
    for r in 1 2 3; do run "$engine" 100 16 "$r"; done
    for scale in 2x 4x; do run "$engine" "$scale" 16 1; done
    # Parallelism at 100%, for the speedup T(1)/T(p).
    for cores in 8 4 2 1; do run "$engine" 100 "$cores" 1; done
  done
done
echo "== done ($(date +%T))"
