"""Correctness checks C1-C10 from report result.tex (tab:correctness_tests).

Each check prints PASS or FAIL with the measured numbers; the exit code is the
number of failed checks. C9 compares the stream's Cassandra alerts with a batch
recomputation from Silver, so it needs the replay to have closed the given days;
C10 does the same for the Flink job (oulad.flink) and oulad.bench.compare covers DuckDB.

Run: python3 -m oulad.checks [C1 C2 ...] [--days 0,40,60]
"""

import argparse
import csv
import sys
from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from oulad import rules, schemas
from oulad.config import settings
from oulad.schemas import SILVER_TABLES, SOURCES
from oulad.spark import get_spark

EXPECTED_CLICKS = 39_605_099
EXPECTED_SOURCE_ROWS = 10_655_280
EXPECTED_SILVER_VLE_ROWS = 8_459_320
EXPECTED_BANKED = 1_909
EXPECTED_IMPUTED = 11

Result = tuple[bool, str]


def _csv_rows(name: str) -> int:
    with open(f"{settings.raw_dir}/{name}.csv", newline="") as f:
        return sum(1 for _ in csv.reader(f)) - 1


def c1(spark: SparkSession, _: argparse.Namespace) -> Result:
    """Bronze row count equals the CSV row count for all 7 tables."""
    diffs = {
        name: (spark.table(f"bronze.{name.lower()}").count(), _csv_rows(name)) for name in SOURCES
    }
    bad = {k: v for k, v in diffs.items() if v[0] != v[1]}
    return not bad, ", ".join(f"{k}={v[0]}" for k, v in diffs.items()) + (f"; mismatched {bad}" if bad else "")


def c2(spark: SparkSession, _: argparse.Namespace) -> Result:
    """sum_click is conserved through deduplication; Silver has 8,459,320 rows."""
    bronze = spark.table("bronze.studentvle").agg(F.sum(F.col("sum_click").cast("long"))).first()[0]
    silver = spark.table("silver.student_vle").agg(
        F.sum("sum_click"), F.sum("n_source_rows"), F.count(F.lit(1))
    ).first()
    gold = spark.table("gold.fact_student_daily_activity").agg(F.sum("sum_click")).first()[0]
    ok = (
        bronze == silver[0] == gold == EXPECTED_CLICKS
        and silver[1] == EXPECTED_SOURCE_ROWS
        and silver[2] == EXPECTED_SILVER_VLE_ROWS
    )
    return ok, f"sum_click bronze={bronze} silver={silver[0]} gold={gold}; n_source_rows={silver[1]}; silver rows={silver[2]}"


GOLD_KEYS = {
    "dim_student": rules.ENROLMENT,
    "dim_module_presentation": ("code_module", "code_presentation"),
    "dim_material": ("id_site", "code_module", "code_presentation"),
    "dim_assessment": ("id_assessment",),
    "dim_day": ("day",),
    "fact_student_daily_activity": SILVER_TABLES["studentVle"][1],
    "fact_assessment_submission": ("id_assessment", "id_student"),
    "fact_enrollment_outcome": rules.ENROLMENT,
    "mart_student_weekly": (*rules.ENROLMENT, "week"),
    "mart_cohort_weekly": ("code_module", "code_presentation", "week"),
    "feature_snapshot_weekly": (*rules.ENROLMENT, "week"),
}


def _duplicate_keys(df: DataFrame, keys: tuple[str, ...]) -> int:
    return df.groupBy(*keys).count().filter("count > 1").count()


def c3(spark: SparkSession, _: argparse.Namespace) -> Result:
    """Primary keys are unique in every Silver and Gold table."""
    tables = {f"silver.{t}": k for t, k in SILVER_TABLES.values()} | {f"gold.{t}": k for t, k in GOLD_KEYS.items()}
    dupes = {t: _duplicate_keys(spark.table(t), k) for t, k in tables.items()}
    bad = {t: n for t, n in dupes.items() if n}
    return not bad, f"{len(tables)} tables checked" + (f"; duplicates {bad}" if bad else ", 0 duplicate keys")


def c4(spark: SparkSession, _: argparse.Namespace) -> Result:
    """Every fact foreign key exists in its dimension."""
    g = lambda t: spark.table(f"gold.{t}")  # noqa: E731
    pairs = {
        "daily_activity->dim_student": (g("fact_student_daily_activity"), g("dim_student"), rules.ENROLMENT),
        "daily_activity->dim_material": (g("fact_student_daily_activity"), g("dim_material"), ("id_site", "code_module", "code_presentation")),
        "daily_activity->dim_day": (g("fact_student_daily_activity").withColumnRenamed("date", "day"), g("dim_day"), ("day",)),
        "submission->dim_assessment": (g("fact_assessment_submission"), g("dim_assessment"), ("id_assessment",)),
        "submission->dim_student": (g("fact_assessment_submission"), g("dim_student"), rules.ENROLMENT),
        "outcome->dim_student": (g("fact_enrollment_outcome"), g("dim_student"), rules.ENROLMENT),
        "outcome->dim_module_presentation": (g("fact_enrollment_outcome"), g("dim_module_presentation"), ("code_module", "code_presentation")),
    }
    orphans = {name: f.join(d, list(k), "left_anti").count() for name, (f, d, k) in pairs.items()}
    bad = {k: v for k, v in orphans.items() if v}
    return not bad, f"{len(pairs)} relationships" + (f"; orphans {bad}" if bad else ", 0 orphan keys")


def c5(spark: SparkSession, _: argparse.Namespace) -> Result:
    """Value domains: score in [0, 100] or null; valid categories; sum_click > 0."""
    s = lambda t: spark.table(f"silver.{t}")  # noqa: E731
    bad = {
        "score": s("student_assessment").filter(~F.col("score").between(0, 100)).count(),
        "final_result": s("student_info").filter(~F.col("final_result").isin(*schemas.FINAL_RESULTS)).count(),
        "assessment_type": s("assessments").filter(~F.col("assessment_type").isin(*schemas.ASSESSMENT_TYPES)).count(),
        "imd_band": s("student_info").filter(F.col("imd_band").isNotNull() & ~F.col("imd_band").isin(*schemas.IMD_BANDS)).count(),
        "sum_click": s("student_vle").filter(F.col("sum_click") <= 0).count(),
    }
    return not any(bad.values()), ", ".join(f"{k} invalid={v}" for k, v in bad.items())


def c6(spark: SparkSession, _: argparse.Namespace) -> Result:
    """No '?' left; nulls per column equal the source's '?' count; 11 imputed deadlines."""
    mismatched, leftover = [], 0
    for source, columns in SOURCES.items():
        bronze = spark.table(f"bronze.{source.lower()}")
        silver = spark.table(f"silver.{SILVER_TABLES[source][0]}")
        markers = bronze.agg(*[F.sum((F.trim(c) == schemas.MISSING_TOKEN).cast("int")).alias(c) for c in columns]).first()
        if source == "studentVle":
            continue  # deduplicated; its columns have no '?' at the source
        nulls = silver.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in columns]).first()
        leftover += sum(silver.filter(F.col(c) == schemas.MISSING_TOKEN).count() for c, t in silver.dtypes if t == "string" and c in columns)
        for c in columns:
            expected = markers[c] or 0
            if source == "assessments" and c == "date":
                expected = 0  # imputed
            if (nulls[c] or 0) != expected:
                mismatched.append(f"{source}.{c}: nulls={nulls[c]} '?'={markers[c]}")
    imputed = spark.table("silver.assessments").filter("deadline_imputed").count()
    imd_nulls = spark.table("silver.student_info").filter(F.col("imd_band").isNull()).count()
    ok = not mismatched and leftover == 0 and imputed == EXPECTED_IMPUTED
    return ok, f"'?' left={leftover}; imd_band nulls={imd_nulls}; deadline_imputed={imputed}" + (
        f"; mismatched {mismatched}" if mismatched else ""
    )


def c7(spark: SparkSession, _: argparse.Namespace) -> Result:
    """1,909 banked rows have status banked; no 'missing' row for a student unregistered by the deadline."""
    f = spark.table("gold.fact_assessment_submission")
    banked = f.filter(F.col("is_banked")).count()
    banked_status = f.filter(F.col("status") == schemas.STATUS_BANKED).count()
    reg = spark.table("silver.student_registration").select(*rules.ENROLMENT, "date_unregistration")
    wrong_missing = (
        f.filter(F.col("status") == schemas.STATUS_MISSING)
        .join(reg, list(rules.ENROLMENT))
        .filter(F.col("date_unregistration") <= F.col("deadline"))
        .count()
    )
    ok = banked == banked_status == EXPECTED_BANKED and wrong_missing == 0
    return ok, f"is_banked rows={banked}, status banked={banked_status}, missing-but-unregistered={wrong_missing}"


def c8(spark: SparkSession, _: argparse.Namespace) -> Result:
    """No leakage: events used <= snapshot day; no label or unregistration column; train/test years disjoint."""
    snap = spark.table("gold.feature_snapshot_weekly")
    late = snap.filter(F.col("last_event_day") > F.col("snapshot_day")).count()
    forbidden = {"final_result", "date_unregistration"} & set(snap.columns)
    scores = spark.table("gold.risk_scores")
    scored_2013 = scores.filter(F.col("code_presentation").startswith("2013")).count()
    ok = late == 0 and not forbidden and scored_2013 == 0
    return ok, f"rows with events after snapshot day={late}; forbidden columns={sorted(forbidden) or 'none'}; 2013 (training) rows scored={scored_2013}"


def _stream_vs_batch(spark: SparkSession, args: argparse.Namespace, table: str) -> Result:
    """Alerts in a Cassandra table equal a batch recomputation from Silver on each given day."""
    stream = (
        spark.read.format("org.apache.spark.sql.cassandra")
        .options(keyspace=settings.cassandra_keyspace, table=table)
        .load()
    )
    registrations = spark.table("silver.student_registration")
    courses = spark.table("silver.courses")
    clicks = spark.table("silver.student_vle")
    cols = ["code_module", "code_presentation", "sim_day", "id_student", "days_inactive", "clicks_7d", "reason"]
    report = []
    ok = True
    for day in args.days:
        batch = rules.compute_alerts(
            clicks, registrations, courses, day, settings.alert_inactive_days, settings.alert_low_activity_ratio
        ).select(*cols)
        streamed = stream.filter(F.col("sim_day") == day).select(*cols)
        n_stream, n_batch = streamed.count(), batch.count()
        diff = streamed.exceptAll(batch).count() + batch.exceptAll(streamed).count()
        ok &= diff == 0 and n_stream > 0
        report.append(f"day {day}: stream={n_stream} batch={n_batch} diff={diff}")
    return ok, "; ".join(report)


def c9(spark: SparkSession, args: argparse.Namespace) -> Result:
    """Stream alerts in Cassandra equal a batch recomputation from Silver on each given day."""
    return _stream_vs_batch(spark, args, "alerts_by_module")


def c10(spark: SparkSession, args: argparse.Namespace) -> Result:
    """Phương án A (Flink) alerts equal the same batch recomputation as C9."""
    # The batch half of C10, phương án B (DuckDB), is oulad.bench.compare.
    return _stream_vs_batch(spark, args, "alerts_by_module_flink")


CHECKS: dict[str, Callable[[SparkSession, argparse.Namespace], Result]] = {
    "C1": c1, "C2": c2, "C3": c3, "C4": c4, "C5": c5, "C6": c6, "C7": c7, "C8": c8, "C9": c9, "C10": c10,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("checks", nargs="*", default=[c for c in CHECKS if c not in ("C9", "C10")], help="default: C1-C8")
    parser.add_argument("--days", type=lambda s: [int(x) for x in s.split(",")], default=[0, 40, 60],
                        help="simulated days compared by C9 and C10")
    args = parser.parse_args()

    spark = get_spark("oulad-checks")
    failed = 0
    for name in args.checks:
        ok, detail = CHECKS[name.upper()](spark, args)
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'} {name.upper()}: {CHECKS[name.upper()].__doc__}\n     {detail}", flush=True)
    spark.stop()
    sys.exit(failed)


if __name__ == "__main__":
    main()
