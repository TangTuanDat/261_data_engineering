"""Time the batch branch (Bronze, Silver, Gold) on Spark + Delta or on DuckDB (phương án B).

Each run reads one scale of the raw CSVs (oulad.bench.scale) and writes into its own
directory under _bench, so the benchmark never touches the tables the application
reads. Spark runs the unchanged oulad.batch jobs in one local[N] session with an
in-memory catalog instead of the Hive Metastore. Seconds per step are appended to
_bench/results.jsonl.

Run: python3 -m oulad.bench.batch {spark,duckdb} --scale 100 --cores 16 --run 1
"""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from oulad.bench.scale import BENCH_DIR, raw_dir
from oulad.config import settings


def run_spark(raw: Path, out: Path, cores: int, memory: str) -> dict[str, float]:
    from pyspark.sql import SparkSession

    from oulad.batch import bronze, gold, silver

    # The jobs read their paths from settings; point them at this run.
    object.__setattr__(settings, "raw_dir", str(raw))
    object.__setattr__(settings, "lakehouse_dir", str(out))

    seconds = {}
    start = time.perf_counter()
    # get_spark() in each job returns this session, so its master and catalog apply.
    spark = (
        SparkSession.builder.appName("oulad-bench")
        .master(f"local[{cores}]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.warehouse.dir", f"file://{out}/warehouse")
        .getOrCreate()
    )
    seconds["startup"] = time.perf_counter() - start
    stop = SparkSession.stop
    SparkSession.stop = lambda self: None  # the jobs stop their session; keep it for the next step
    try:
        for step, job in (("bronze", bronze), ("silver", silver), ("gold", gold)):
            start = time.perf_counter()
            job.main()
            seconds[step] = time.perf_counter() - start
            print(f"{step}: {seconds[step]:.1f}s", flush=True)
    finally:
        SparkSession.stop = stop
        spark.stop()
    return seconds


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("engine", choices=("spark", "duckdb"))
    parser.add_argument("--scale", default="100", help="10, 25, 50, 100, 2x, 4x")
    parser.add_argument("--cores", type=int, default=16, help="Spark local[N] / DuckDB threads")
    parser.add_argument("--memory", default="2g", help="Spark driver memory / DuckDB memory_limit")
    parser.add_argument("--run", type=int, default=1)
    args = parser.parse_args()

    raw = raw_dir(args.scale)
    run_id = f"{args.scale}-c{args.cores}-r{args.run}"
    out = BENCH_DIR / args.engine / run_id
    if out.exists() or out.with_suffix(".duckdb").exists():
        raise SystemExit(f"{out} exists; choose another --run")
    out.parent.mkdir(parents=True, exist_ok=True)

    if args.engine == "spark":
        seconds = run_spark(raw, out, args.cores, args.memory)
    else:
        from oulad.bench import duckdb_batch

        seconds = duckdb_batch.run(str(raw), f"{out}.duckdb", args.cores, args.memory.upper() + "B")

    record = {
        "engine": args.engine, "scale": args.scale, "cores": args.cores, "run": args.run,
        "memory": args.memory, "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        **{f"{k}_s": round(v, 2) for k, v in seconds.items()},
        "total_s": round(sum(v for k, v in seconds.items() if k != "startup"), 2),
    }
    with open(BENCH_DIR / "results.jsonl", "a") as f:
        f.write(json.dumps(record) + "\n")
    print(json.dumps(record))


if __name__ == "__main__":
    main()
