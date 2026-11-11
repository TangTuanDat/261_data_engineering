"""Check C10 (batch): phương án B produces the same Silver and Gold tables as Spark.

Exports every Silver and Gold table of a DuckDB run to Parquet, then compares each
with the Spark table of the same name row by row (EXCEPT ALL both ways). DuckDB
columns are cast to the Spark type first; doubles are rounded to 6 decimals, since
the two engines may sum floating-point values in a different order.

Run: python3 -m oulad.bench.compare --db duckdb/100-c16-r1.duckdb
"""

import argparse
import sys
from pathlib import Path

import duckdb
from pyspark.sql import functions as F

from oulad.bench.scale import BENCH_DIR
from oulad.spark import get_spark

# Bronze keeps lineage columns that differ by engine; rejects are compared by count.
SKIP = {"silver.rejects"}


def export(db: Path) -> dict[str, Path]:
    out = db.with_suffix("")
    out = out.parent / f"{out.name}-parquet"
    out.mkdir(exist_ok=True)
    con = duckdb.connect(str(db), read_only=True)
    tables = con.execute(
        "SELECT table_schema || '.' || table_name FROM information_schema.tables "
        "WHERE table_schema IN ('silver', 'gold') ORDER BY 1"
    ).fetchall()
    paths = {}
    for (table,) in tables:
        path = out / f"{table}.parquet"
        con.execute(f"COPY {table} TO '{path}' (FORMAT parquet)")
        paths[table] = path
    con.close()
    return paths


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", required=True, help="DuckDB file, absolute or relative to _bench")
    db = Path(parser.parse_args().db)
    db = db if db.is_absolute() else BENCH_DIR / db

    paths = export(db)
    spark = get_spark("oulad-compare")
    failed = 0
    for table, path in paths.items():
        theirs = spark.read.parquet(str(path))
        ours = spark.table(table)
        if set(ours.columns) != set(theirs.columns):
            failed += 1
            print(f"FAIL {table}: columns differ: spark only {set(ours.columns) - set(theirs.columns)}, "
                  f"duckdb only {set(theirs.columns) - set(ours.columns)}", flush=True)
            continue

        def norm(df, types=dict(ours.dtypes)):
            return df.select(*[
                F.round(F.col(c).cast(t), 6).alias(c) if t in ("double", "float") else F.col(c).cast(t).alias(c)
                for c, t in types.items()
            ])

        a, b = norm(ours), norm(theirs)
        n_a, n_b = a.count(), b.count()
        diff = 0 if table in SKIP else a.exceptAll(b).count() + b.exceptAll(a).count()
        ok = n_a == n_b and diff == 0
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'} {table}: spark={n_a} duckdb={n_b} differing rows={diff}", flush=True)
    print(f"C10 batch: {len(paths) - failed}/{len(paths)} tables identical", flush=True)
    spark.stop()
    sys.exit(failed)


if __name__ == "__main__":
    main()
