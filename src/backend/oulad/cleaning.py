"""Cleaning functions shared by the Silver batch job and the streaming job.

Both branches call the same DataFrame functions, so each rule is written once
(report: architect.tex, Lambda-plus-medallion design, tab:silver_rules).
"""

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from oulad.schemas import MISSING_TOKEN, SOURCES, TYPES

CLICK_KEY = ("id_student", "code_module", "code_presentation", "id_site", "date")


def missing_to_null(col: Column) -> Column:
    """Map OULAD's '?' marker and empty strings to null."""
    return F.when(F.trim(col).isin(MISSING_TOKEN, ""), None).otherwise(F.trim(col))


def cast_typed(
    raw: DataFrame, source: str, passthrough: Sequence[str] = ()
) -> tuple[DataFrame, DataFrame]:
    """Null the missing markers and cast each column to its Silver type.

    Returns (typed rows, rejected rows). A row is rejected when a present value
    does not cast; rejects keep the raw row as JSON and the failing columns.
    Passthrough columns are kept unchanged on the typed rows.
    """
    columns = SOURCES[source]
    types = TYPES[source]
    nulled = raw.select(*[missing_to_null(F.col(c)).alias(c) for c in columns], *passthrough)
    typed = nulled.select(
        *passthrough,
        *[F.col(c).cast(types[c]).alias(c) if c in types else F.col(c) for c in columns],
        *[F.col(c).alias(f"_raw_{c}") for c in types],
    )
    failed = F.array_compact(F.array(*[
        F.when(F.col(f"_raw_{c}").isNotNull() & F.col(c).isNull(), F.lit(c)) for c in types
    ])) if types else F.array()
    typed = typed.withColumn("_failed", failed)
    good = typed.filter(F.size("_failed") == 0).select(*columns, *passthrough)
    rejects = typed.filter(F.size("_failed") > 0).select(
        F.lit(source).alias("source"),
        F.to_json(F.struct(*[F.col(f"_raw_{c}").alias(c) if c in types else F.col(c) for c in columns]))
        .alias("raw_row"),
        F.concat_ws(",", "_failed").alias("failed_columns"),
    )
    return good, rejects


def with_week(df: DataFrame, date_col: str = "date", out: str = "week") -> DataFrame:
    """Relative day to relative week: floor(date / 7), so day -1 is week -1."""
    return df.withColumn(out, F.floor(F.col(date_col) / 7).cast("int"))


def normalize_imd_band(student_info: DataFrame) -> DataFrame:
    """'10-20' is the only band written without '%'."""
    return student_info.withColumn(
        "imd_band", F.when(F.col("imd_band") == "10-20", "10-20%").otherwise(F.col("imd_band"))
    )


def impute_deadlines(assessments: DataFrame, courses: DataFrame) -> DataFrame:
    """Exams without a date take place at the end of the presentation (OU dataset notes)."""
    length = courses.select("code_module", "code_presentation", "module_presentation_length")
    return (
        assessments.join(length, ["code_module", "code_presentation"], "left")
        .withColumn("deadline_imputed", F.col("date").isNull())
        .withColumn("date", F.coalesce("date", "module_presentation_length"))
        .drop("module_presentation_length")
    )


def flag_unregistered(registrations: DataFrame) -> DataFrame:
    """A null unregistration date means the student never unregistered."""
    return registrations.withColumn("is_unregistered", F.col("date_unregistration").isNotNull())


def dedupe_daily_clicks(vle_clicks: DataFrame) -> DataFrame:
    """Collapse duplicate (student, module, presentation, site, date) rows, summing sum_click
    and keeping the source row count as n_source_rows (check C2).

    Re-aggregating already deduplicated rows sums their n_source_rows instead of counting.
    """
    n_rows = F.sum("n_source_rows") if "n_source_rows" in vle_clicks.columns else F.count(F.lit(1))
    return vle_clicks.groupBy(*CLICK_KEY).agg(
        F.sum("sum_click").cast("int").alias("sum_click"),
        n_rows.cast("int").alias("n_source_rows"),
    )


def flag_after_unregistration(vle_clicks: DataFrame, registrations: DataFrame) -> DataFrame:
    """Mark clicks dated after the student's unregistration date. Silver keeps them;
    engagement metrics drop them through engagement_only()."""
    unreg = registrations.select(
        "id_student", "code_module", "code_presentation", "date_unregistration"
    )
    return (
        vle_clicks.join(unreg, ["id_student", "code_module", "code_presentation"], "left")
        .withColumn(
            "after_unregistration",
            F.coalesce(F.col("date") > F.col("date_unregistration"), F.lit(False)),
        )
        .drop("date_unregistration")
    )


def engagement_only(vle_clicks: DataFrame) -> DataFrame:
    """Clicks that count towards class engagement (data.tex: not after unregistration)."""
    return vle_clicks.filter(~F.col("after_unregistration"))


def registered_on(day: Column) -> Column:
    """True when the enrolment is active on `day`: registered by then and not yet unregistered.

    A missing registration date counts as registered from the start.
    """
    return (F.col("date_registration").isNull() | (F.col("date_registration") <= day)) & (
        F.col("date_unregistration").isNull() | (F.col("date_unregistration") > day)
    )
