"""Streaming benchmark: Spark Structured Streaming against Flink (phương án A).

Each run replays into its own topics (KAFKA_TOPIC_PREFIX), so no reset is needed:
  topics   create the run's three topics.
  spark    run the unchanged oulad.streaming.alerts job on those topics, with its
           checkpoint and stream tables under _bench/stream/<prefix> and an in-memory
           catalog that points at the application's Silver reference tables.
  latency  per simulated day d: write time of d's last alert in Cassandra (WRITETIME)
           minus gen_ts of d's clock event, i.e. from the moment the producer finished
           sending day d to the moment its alerts were stored. The first 25% of days
           are skipped as warm-up (Karimov et al.); p50/p95/p99 and the trend over the
           run (a latency that keeps growing means the input rate is not sustainable)
           are appended to _bench/stream_results.jsonl.

Run: python3 -m oulad.bench.stream topics --prefix bench-s5
     KAFKA_TOPIC_PREFIX=bench-s5 python3 -m oulad.bench.stream spark
     python3 -m oulad.bench.stream wait --prefix bench-s5 --engine spark
     python3 -m oulad.bench.stream latency --prefix bench-s5 --engine spark --seconds-per-day 5
The whole matrix: scripts/bench-stream.sh
"""

import argparse
import json
import statistics
import time
import uuid
from datetime import datetime, timezone

from oulad.bench.scale import BENCH_DIR
from oulad.config import settings

TABLES = {"spark": "alerts_by_module", "flink": "alerts_by_module_flink"}
REFERENCE_TABLES = ("student_registration", "courses", "assessments")


def create_topics(prefix: str) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    object.__setattr__(settings, "topic_prefix", prefix)
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    topics = [
        NewTopic(settings.topic_vle_clicks, 4, 1),
        NewTopic(settings.topic_submissions, 4, 1),
        NewTopic(settings.topic_clock, 1, 1),  # the clock stays in order
    ]
    for name, future in admin.create_topics(topics).items():
        future.result()
        print(f"created {name}")


def run_spark() -> None:
    from pyspark.sql import SparkSession

    # Same session settings as the application's job, but nothing shared with it.
    app_silver = settings.layer_path("silver")
    object.__setattr__(settings, "lakehouse_dir", str(BENCH_DIR / "stream" / settings.topic_prefix))
    SparkSession.builder.appName("oulad-bench-stream").config(
        "spark.sql.catalogImplementation", "in-memory"
    ).config("spark.sql.warehouse.dir", f"file://{settings.lakehouse_dir}/warehouse").getOrCreate()

    from oulad.spark import ensure_layer_databases, get_spark
    from oulad.streaming import alerts  # reads settings.checkpoint_dir on import

    spark = get_spark("oulad-bench-stream")
    ensure_layer_databases(spark)
    for table in REFERENCE_TABLES:
        spark.sql(f"CREATE TABLE IF NOT EXISTS silver.{table} USING DELTA LOCATION '{app_silver}/{table}'")
    print(f"topics {settings.topic_prefix}.*, checkpoint {alerts.CHECKPOINT}", flush=True)
    alerts.main()


def clock_times(prefix: str) -> dict[int, int]:
    """Simulated day -> gen_ts (epoch ms) of its clock event."""
    from confluent_kafka import Consumer

    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": f"bench-latency-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([f"{prefix}.sim.clock"])
    times, idle_since = {}, time.monotonic()
    while time.monotonic() - idle_since < 5:
        msg = consumer.poll(0.5)
        if msg is None or msg.error():
            continue
        event = json.loads(msg.value())
        times[int(event["date"])] = int(event["gen_ts"])
        idle_since = time.monotonic()
    consumer.close()
    return times


def write_times(table: str, days: list[int]) -> dict[int, int]:
    """Simulated day -> write time (epoch ms) of its last alert row."""
    from cassandra.cluster import Cluster

    session = Cluster([settings.cassandra_host]).connect(settings.cassandra_keyspace)
    stmt = session.prepare(
        f"SELECT writetime(reason) AS t FROM {table} WHERE code_module = ? AND code_presentation = ? AND sim_day = ?"
    )
    classes = [(r.code_module, r.code_presentation) for r in session.execute(f"SELECT DISTINCT code_module, code_presentation FROM {table}")]
    result = {}
    for day in days:
        stamps = [r.t for m, p in classes for r in session.execute(stmt, (m, p, day))]
        if stamps:
            result[day] = max(stamps) // 1000
    return result


def _percentile(values: list[float], q: float) -> float:
    values = sorted(values)
    pos = q * (len(values) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (pos - lo)


def latency(prefix: str, engine: str, seconds_per_day: float, note: str) -> None:
    clocks = clock_times(prefix)
    writes = write_times(TABLES[engine], sorted(clocks))
    series = {d: (writes[d] - clocks[d]) / 1000 for d in sorted(writes)}
    for d, s in series.items():
        print(f"day {d}: {s:.2f}s")
    days = list(series)
    measured = days[len(days) // 4:]
    values = [series[d] for d in measured]
    slope = statistics.linear_regression(measured, values).slope if len(values) > 1 else 0.0
    record = {
        "engine": engine, "prefix": prefix, "seconds_per_day": seconds_per_day, "note": note,
        "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "days": f"{days[0]}..{days[-1]}", "measured_days": len(values),
        "p50_s": round(_percentile(values, 0.5), 2), "p95_s": round(_percentile(values, 0.95), 2),
        "p99_s": round(_percentile(values, 0.99), 2), "max_s": round(max(values), 2),
        "slope_s_per_day": round(slope, 3),
    }
    with open(BENCH_DIR / "stream_results.jsonl", "a") as f:
        f.write(json.dumps(record) + "\n")
    print(json.dumps(record))


def wait(prefix: str, engine: str, day: int, timeout: float) -> None:
    """Block until the alerts of `day` are written after its clock event, or exit 1 on timeout."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        clock = clock_times(prefix).get(day)
        written = write_times(TABLES[engine], [day]).get(day) if clock else None
        if clock and written and written >= clock:
            print(f"day {day} written {(written - clock) / 1000:.1f}s after its clock event", flush=True)
            return
        time.sleep(10)
    raise SystemExit(f"timeout: day {day} not written by {engine}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("topics", "spark", "latency", "wait"))
    parser.add_argument("--day", type=int, default=60, help="wait: last simulated day of the replay")
    parser.add_argument("--timeout", type=float, default=1800, help="wait: seconds")
    parser.add_argument("--prefix", default=settings.topic_prefix)
    parser.add_argument("--engine", choices=tuple(TABLES), default="spark")
    parser.add_argument("--seconds-per-day", type=float, default=0.0)
    parser.add_argument("--note", default="")
    args = parser.parse_args()
    if args.command == "topics":
        create_topics(args.prefix)
    elif args.command == "spark":
        run_spark()
    elif args.command == "wait":
        wait(args.prefix, args.engine, args.day, args.timeout)
    else:
        latency(args.prefix, args.engine, args.seconds_per_day, args.note)


if __name__ == "__main__":
    main()
