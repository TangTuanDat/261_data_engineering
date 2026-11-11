"""Serving-query benchmark (report result.tex): response times of the application's queries.

  api     every screen's main request through the HTTP API, as the browser sends it:
          Cassandra for BR1, BR2, BR5 and Spark SQL over Gold for BR3, BR4, BR6.
  gold    the Gold SQL behind BR3, BR4, BR6 on the Spark Thrift Server and on the
          DuckDB database of phương án B. The SQL is captured from the API's own
          endpoint functions, so both engines run the queries the application sends.

Each query runs WARMUP times, then RUNS times; p50 and p95 in milliseconds are printed
and appended to _bench/serving_results.jsonl.

Run (API image, with the lakehouse volume mounted read-only):
  python3 -m oulad.bench.serving [--db duckdb/100-c16-r1.duckdb]
"""

import argparse
import json
import re
import time
import urllib.request
from datetime import datetime, timezone

from oulad.api import main as api
from oulad.bench.scale import BENCH_DIR

WARMUP, RUNS = 5, 100
API = "http://api:8000/api"
M, P = "FFF", "2014J"
REQUESTS = {
    "BR1 alerts": f"/alerts?module={M}&presentation={P}&page=1&page_size=50",
    "BR2 submission status": "/assessments/34899/status",
    "BR3 student progress": f"/students/31296/progress?module={M}&presentation={P}",
    "BR4 least-used materials": f"/materials/least-used?module={M}&presentation={P}&limit=5",
    "BR5 risk scores": f"/risk?module={M}&presentation={P}&week=4&limit=20",
    "BR6 outcomes by IMD band": "/outcomes?dimension=imd_band",
}


def _percentiles(samples: list[float]) -> dict[str, float]:
    s = sorted(samples)
    return {"p50_ms": round(s[len(s) // 2], 1), "p95_ms": round(s[int(len(s) * 0.95) - 1], 1)}


def _time(fn) -> dict[str, float]:
    for _ in range(WARMUP):
        fn()
    samples = []
    for _ in range(RUNS):
        start = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - start) * 1000)
    return _percentiles(samples)


def _get(path: str) -> None:
    with urllib.request.urlopen(API + path, timeout=60) as resp:
        resp.read()


def captured_sql() -> dict[str, tuple[str, dict | None]]:
    """The Gold queries of BR3, BR4, BR6, captured from the API endpoints."""
    seen = []
    real = api.spark_sql
    api.spark_sql = lambda query, params=None: seen.append((query, params)) or [{}]
    try:
        queries = {}
        for name, call in (
            ("BR3 student progress", lambda: api.progress(31296, M, P)),
            ("BR4 least-used materials", lambda: api.least_used(M, P, 5)),
            ("BR6 outcomes by IMD band", lambda: api.outcomes("imd_band", None, None)),
        ):
            call()
            queries[name] = seen.pop()
        return queries
    finally:
        api.spark_sql = real


def _duckdb_sql(query: str, params: dict | None) -> str:
    """Inline the pyhive parameters and turn Spark's double literal 1D into 1.0."""
    if params:
        query = query % {k: f"'{v}'" if isinstance(v, str) else v for k, v in params.items()}
    return re.sub(r"\b([01])D\b", r"\1.0", query)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default="duckdb/100-c16-r1.duckdb", help="DuckDB file, relative to _bench")
    args = parser.parse_args()

    import duckdb

    con = duckdb.connect(str(BENCH_DIR / args.db), read_only=True)
    results = []
    for name, path in REQUESTS.items():
        results.append({"query": name, "path": "api", **_time(lambda: _get(path))})
    for name, (query, params) in captured_sql().items():
        sql = _duckdb_sql(query, params)
        n_spark, n_duck = len(api.spark_sql(query, params)), len(con.execute(sql).fetchall())
        if n_spark != n_duck:
            raise SystemExit(f"{name}: Spark returned {n_spark} rows, DuckDB {n_duck}")
        results.append({"query": name, "path": "spark-thrift", "rows": n_spark, **_time(lambda: api.spark_sql(query, params))})
        results.append({"query": name, "path": "duckdb", "rows": n_duck, **_time(lambda: con.execute(sql).fetchall())})

    at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with open(BENCH_DIR / "serving_results.jsonl", "a") as f:
        for r in results:
            f.write(json.dumps({"at": at, **r}) + "\n")
            print(f"{r['query']:<28} {r['path']:<13} p50={r['p50_ms']:>8} ms  p95={r['p95_ms']:>8} ms")


if __name__ == "__main__":
    main()
