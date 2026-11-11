#!/usr/bin/env bash
# Streaming benchmark matrix (report result.tex): Spark Structured Streaming against Flink
# (phương án A). Each run replays days -25..60 at a fixed pace into its own topics, waits
# until the engine has written day 60, then records the per-day latency.
# Results: lakehouse volume, _bench/stream_results.jsonl.
#
#   scripts/bench-stream.sh [spark|flink ...]     # default: both, paces 5 2 1 0.5 s/day
set -u
cd "$(dirname "$0")/.."
PACES="${PACES:-5 2 1 0.5}"
TAG="${TAG:-$(date +%H%M)}"
bench() { docker compose run --rm "$@" 2>&1 | grep -vE 'Container|level=warning|^WARN|NativeCodeLoader|log level|setLogLevel'; }

for engine in ${@:-spark flink}; do
  for pace in $PACES; do
    prefix="bench-$TAG-$engine-${pace/./p}"
    echo "== $engine pace=${pace}s/day prefix=$prefix ($(date +%T))"
    bench spark-batch python3 -m oulad.bench.stream topics --prefix "$prefix"
    if [ "$engine" = spark ]; then
      docker compose run -d --name "$prefix" -e KAFKA_TOPIC_PREFIX="$prefix" \
        -e SPARK_STALL_WATCHDOG="${SPARK_STALL_WATCHDOG:-0}" spark-batch \
        python3 -m oulad.bench.stream spark >/dev/null 2>&1
    else
      KAFKA_TOPIC_PREFIX="$prefix" docker compose --profile flink up -d --force-recreate flink-alerts >/dev/null 2>&1
    fi
    sleep 60  # let the engine start and subscribe before the first event
    bench -e KAFKA_TOPIC_PREFIX="$prefix" replay-producer \
      python3 -m oulad.streaming.replay_producer --seconds-per-day "$pace" | grep -E 'replay done|Error'
    bench spark-batch python3 -m oulad.bench.stream wait --prefix "$prefix" --engine "$engine" --timeout 2400
    if [ "$engine" = spark ]; then
      docker stop "$prefix" >/dev/null && docker rm "$prefix" >/dev/null
    else
      docker compose --profile flink stop flink-alerts >/dev/null 2>&1
    fi
    bench spark-batch python3 -m oulad.bench.stream latency --prefix "$prefix" --engine "$engine" \
      --seconds-per-day "$pace" | grep -E '^\{'
  done
done
echo "== done ($(date +%T))"
