"""Silver: typed, validated, de-duplicated tables built from Bronze.

Applies the quality rules in report data.tex (missing markers, duplicate click rows,
clicks after unregistration, banked assessments, imputed deadlines) through
oulad.cleaning, so the streaming job reuses the same rules. Rows whose values do not
cast to the Silver type go to silver.rejects instead.

Run: python3 -m oulad.batch.silver
"""

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from oulad import cleaning
from oulad.delta import merge_table, overwrite_table
from oulad.schemas import SILVER_TABLES, SOURCES
from oulad.spark import ensure_layer_databases, get_spark


def main() -> None:
    spark = get_spark("oulad-silver")
    ensure_layer_databases(spark)

    typed: dict[str, DataFrame] = {}
    rejects: list[DataFrame] = []
    for source in SOURCES:
        good, bad = cleaning.cast_typed(spark.table(f"bronze.{source.lower()}"), source)
        typed[source] = good
        rejects.append(bad)

    registrations = cleaning.flag_unregistered(typed["studentRegistration"])
    clicks = cleaning.flag_after_unregistration(
        cleaning.dedupe_daily_clicks(typed["studentVle"]), registrations
    )
    tables = {
        "courses": typed["courses"],
        "assessments": cleaning.with_week(
            cleaning.impute_deadlines(typed["assessments"], typed["courses"])
        ),
        "vle": typed["vle"],
        "studentInfo": cleaning.normalize_imd_band(typed["studentInfo"]),
        "studentRegistration": registrations,
        "studentAssessment": cleaning.with_week(
            typed["studentAssessment"].withColumn("is_banked", F.col("is_banked") == 1),
            "date_submitted",
            "week_submitted",
        ),
        "studentVle": cleaning.with_week(clicks),
    }

    for source, df in tables.items():
        table, keys = SILVER_TABLES[source]
        n = merge_table(spark, df, "silver", table, keys)
        print(f"silver.{table}: {n} rows")

    n = overwrite_table(spark, reduce(DataFrame.unionByName, rejects), "silver", "rejects")
    print(f"silver.rejects: {n} rows")
    spark.stop()


if __name__ == "__main__":
    main()
