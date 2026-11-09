"""Gold: star schema, marts, and feature snapshots (report architect.tex).

Facts: fact_student_daily_activity, fact_assessment_submission, fact_enrollment_outcome.
Dimensions: dim_student, dim_module_presentation, dim_material, dim_assessment, dim_day.
Marts: mart_student_weekly and mart_cohort_weekly, mart_success_benchmark (BR3);
mart_material_usage and mart_material_summary (BR4).
Features: feature_snapshot_weekly (BR5), point-in-time correct.

Every table is rebuilt from Silver on each run, so reruns are idempotent.

Run: python3 -m oulad.batch.gold
"""

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from oulad.cleaning import engagement_only, registered_on
from oulad.delta import overwrite_table
from oulad.rules import ENROLMENT, submission_status
from oulad.spark import ensure_layer_databases, get_spark

PRESENTATION = ("code_module", "code_presentation")
SOCIAL_SCIENCES = ("AAA", "BBB", "GGG")  # the rest are STEM (Kuzilek et al., 2017)
FIRST_DAY, LAST_DAY = -25, 269
PASSED = ("Pass", "Distinction")


def _quantiles(col: str, prefix: str) -> list[Column]:
    q = F.percentile(col, F.array(F.lit(0.25), F.lit(0.5), F.lit(0.75)))
    return [q[i].alias(f"{prefix}_p{p}") for i, p in enumerate((25, 50, 75))]


def _week_end(week: Column) -> Column:
    return week * 7 + 6


def build_dimensions(spark: SparkSession) -> dict[str, DataFrame]:
    courses = spark.table("silver.courses")
    dim_module_presentation = courses.select(
        *PRESENTATION,
        F.substring("code_presentation", 1, 4).cast("int").alias("year"),
        F.substring("code_presentation", 5, 1).alias("presentation_type"),
        F.when(F.substring("code_presentation", 5, 1) == "B", "February").otherwise("October").alias("start_month"),
        F.col("module_presentation_length").alias("length_days"),
        F.when(F.col("code_module").isin(*SOCIAL_SCIENCES), "Social Sciences").otherwise("STEM").alias("domain"),
    )
    dim_student = spark.table("silver.student_info").select(
        *ENROLMENT, "gender", "region", "highest_education", "imd_band", "age_band", "disability",
        "num_of_prev_attempts", "studied_credits",
    )
    dim_material = spark.table("silver.vle").withColumn(
        "has_planned_week", F.col("week_from").isNotNull()
    )
    seq = Window.partitionBy(*PRESENTATION, "assessment_type").orderBy("deadline", "id_assessment")
    dim_assessment = (
        spark.table("silver.assessments")
        .withColumnRenamed("date", "deadline")
        .withColumnRenamed("week", "deadline_week")
        .withColumn("seq_in_type", F.row_number().over(seq))
    )
    dim_day = (
        spark.range(FIRST_DAY, LAST_DAY + 1)
        .select(F.col("id").cast("int").alias("day"))
        .withColumn("week", F.floor(F.col("day") / 7).cast("int"))
        .withColumn("is_before_start", F.col("day") < 0)
    )
    return {
        "dim_module_presentation": dim_module_presentation,
        "dim_student": dim_student,
        "dim_material": dim_material,
        "dim_assessment": dim_assessment,
        "dim_day": dim_day,
    }


def build_facts(spark: SparkSession, dims: dict[str, DataFrame]) -> dict[str, DataFrame]:
    registrations = spark.table("silver.student_registration")
    info = spark.table("silver.student_info")
    clicks = spark.table("silver.student_vle")

    submissions = spark.table("silver.student_assessment").withColumn("submitted", F.lit(True))
    fact_assessment_submission = (
        registrations.join(dims["dim_assessment"], list(PRESENTATION))
        .join(submissions, ["id_student", "id_assessment"], "left")
        .withColumn(
            "status",
            submission_status(
                F.coalesce("submitted", F.lit(False)),
                F.coalesce("is_banked", F.lit(False)),
                F.col("date_submitted"),
                F.col("deadline"),
                F.col("date_unregistration"),
            ),
        )
        .select(
            "id_assessment", *ENROLMENT, "assessment_type", "deadline", "date_submitted", "is_banked",
            "score", "status",
        )
    )

    engaged = engagement_only(clicks).groupBy(*ENROLMENT).agg(
        F.sum("sum_click").alias("total_clicks"),
        F.countDistinct("date").alias("active_days"),
    )
    fact_enrollment_outcome = (
        registrations.join(info.select(*ENROLMENT, "final_result", "studied_credits", "num_of_prev_attempts"), list(ENROLMENT))
        .join(engaged, list(ENROLMENT), "left")
        .select(
            *ENROLMENT, "final_result", "date_registration", "date_unregistration", "is_unregistered",
            "studied_credits", "num_of_prev_attempts",
            F.coalesce("total_clicks", F.lit(0)).cast("long").alias("total_clicks"),
            F.coalesce("active_days", F.lit(0)).cast("int").alias("active_days"),
        )
    )
    return {
        "fact_student_daily_activity": clicks,
        "fact_assessment_submission": fact_assessment_submission,
        "fact_enrollment_outcome": fact_enrollment_outcome,
    }


def build_student_weekly(spark: SparkSession, facts: dict[str, DataFrame], dims: dict[str, DataFrame]) -> DataFrame:
    """One row per enrolment and week of its presentation, including weeks without clicks.

    Weekly values plus running totals up to the end of the week; the running totals
    only use events dated on or before the week's last day.
    """
    outcome = facts["fact_enrollment_outcome"]
    weeks = dims["dim_module_presentation"].select(
        *PRESENTATION,
        F.explode(F.sequence(F.lit(FIRST_DAY // 7), F.floor((F.col("length_days") - 1) / 7).cast("int"))).alias("week"),
    )
    grid = outcome.select(*ENROLMENT, "final_result", "date_registration", "date_unregistration").join(
        weeks, list(PRESENTATION)
    )

    clicks = (
        engagement_only(facts["fact_student_daily_activity"])
        .groupBy(*ENROLMENT, "week")
        .agg(
            F.sum("sum_click").alias("clicks_week"),
            F.countDistinct("date").alias("active_days_week"),
            F.max("date").alias("last_click_day"),
        )
    )
    subs = (
        facts["fact_assessment_submission"]
        .filter(F.col("status").isin("on_time", "late"))
        .withColumn("week", F.floor(F.col("date_submitted") / 7).cast("int"))
        .groupBy(*ENROLMENT, "week")
        .agg(
            F.count(F.lit(1)).alias("n_submitted_week"),
            F.count("score").alias("n_scored_week"),
            F.sum("score").alias("score_sum_week"),
            F.sum(F.when(F.col("status") == "late", 1).otherwise(0)).alias("n_late_week"),
            F.max("date_submitted").alias("last_submission_day"),
        )
    )
    running = Window.partitionBy(*ENROLMENT).orderBy("week").rowsBetween(Window.unboundedPreceding, 0)
    filled = (
        grid.join(clicks, [*ENROLMENT, "week"], "left")
        .join(subs, [*ENROLMENT, "week"], "left")
        .fillna(0, ["clicks_week", "active_days_week", "n_submitted_week", "n_scored_week", "score_sum_week", "n_late_week"])
    )
    return filled.select(
        *ENROLMENT,
        "week",
        _week_end(F.col("week")).alias("week_end_day"),
        "final_result",
        registered_on(_week_end(F.col("week"))).alias("is_registered"),
        F.col("clicks_week").cast("long"),
        F.sum("clicks_week").over(running).cast("long").alias("clicks_cum"),
        F.col("active_days_week").cast("int"),
        F.sum("active_days_week").over(running).cast("int").alias("active_days_cum"),
        F.sum("n_submitted_week").over(running).cast("int").alias("n_submitted_cum"),
        F.sum("n_late_week").over(running).cast("int").alias("n_late_cum"),
        (F.sum("score_sum_week").over(running) / F.sum("n_scored_week").over(running)).alias("avg_score_cum"),
        F.greatest(
            F.max("last_click_day").over(running), F.max("last_submission_day").over(running)
        ).alias("last_event_day"),
    )


def build_marts(student_weekly: DataFrame, facts: dict[str, DataFrame], dims: dict[str, DataFrame]) -> dict[str, DataFrame]:
    def cohort_stats(df: DataFrame, keys: list[str]) -> DataFrame:
        return df.groupBy(*keys).agg(
            F.count(F.lit(1)).alias("n_students"),
            *_quantiles("clicks_week", "clicks_week"),
            *_quantiles("clicks_cum", "clicks_cum"),
            *_quantiles("avg_score_cum", "avg_score_cum"),
        )

    registered = student_weekly.filter("is_registered")
    mart_cohort_weekly = cohort_stats(registered, [*PRESENTATION, "week"])

    # Benchmark for a presentation: students who passed earlier presentations of the
    # same module and the same type (B or J).
    mp = dims["dim_module_presentation"].select(*PRESENTATION, "year", "presentation_type")
    source = registered.filter(F.col("final_result").isin(*PASSED)).join(mp, list(PRESENTATION))
    target = mp.select(
        F.col("code_module"),
        F.col("code_presentation").alias("target_presentation"),
        F.col("year").alias("target_year"),
        F.col("presentation_type"),
    )
    paired = source.join(target, ["code_module", "presentation_type"]).filter(F.col("year") < F.col("target_year"))
    mart_success_benchmark = (
        cohort_stats(paired, ["code_module", "target_presentation", "week"])
        .join(
            paired.groupBy("code_module", "target_presentation").agg(
                F.concat_ws(",", F.sort_array(F.collect_set("code_presentation"))).alias("source_presentations")
            ),
            ["code_module", "target_presentation"],
        )
        .withColumnRenamed("target_presentation", "code_presentation")
    )

    # BR4: usage rates are per final-result group, over every enrolment of the presentation.
    outcome = facts["fact_enrollment_outcome"].withColumn(
        "passed", F.col("final_result").isin(*PASSED)
    )
    group_sizes = outcome.groupBy(*PRESENTATION).agg(
        F.count(F.lit(1)).alias("n_enrolled"),
        F.sum(F.col("passed").cast("int")).alias("n_enrolled_passed"),
        F.sum((~F.col("passed")).cast("int")).alias("n_enrolled_not_passed"),
    )
    usage = engagement_only(facts["fact_student_daily_activity"]).join(
        outcome.select(*ENROLMENT, "passed"), list(ENROLMENT)
    )
    material = dims["dim_material"].select("id_site", *PRESENTATION, "activity_type", "week_from", "week_to", "has_planned_week")

    def usage_stats() -> list[Column]:
        return [
            F.sum("sum_click").cast("long").alias("total_clicks"),
            F.countDistinct("id_student").alias("n_students"),
            F.countDistinct(F.when(F.col("passed"), F.col("id_student"))).alias("n_students_passed"),
            F.countDistinct(F.when(~F.col("passed"), F.col("id_student"))).alias("n_students_not_passed"),
        ]

    def with_rates(df: DataFrame) -> DataFrame:
        return (
            df.join(group_sizes, list(PRESENTATION))
            .withColumn("usage_rate", F.col("n_students") / F.col("n_enrolled"))
            .withColumn("usage_rate_passed", F.col("n_students_passed") / F.col("n_enrolled_passed"))
            .withColumn("usage_rate_not_passed", F.col("n_students_not_passed") / F.col("n_enrolled_not_passed"))
            .withColumn("usage_rate_gap", F.col("usage_rate_passed") - F.col("usage_rate_not_passed"))
        )

    weekly_usage = usage.groupBy("id_site", *PRESENTATION, "week").agg(*usage_stats())
    mart_material_usage = with_rates(
        weekly_usage.join(material, ["id_site", *PRESENTATION])
        .withColumn(
            "in_planned_window",
            F.when(F.col("has_planned_week"), F.col("week").between(F.col("week_from"), F.col("week_to"))),
        )
    )
    # Every material, including those nobody opened (BR4: least-used materials).
    totals = usage.groupBy("id_site", *PRESENTATION).agg(
        *usage_stats(), F.min("week").alias("first_week"), F.max("week").alias("last_week")
    )
    mart_material_summary = with_rates(
        material.join(totals, ["id_site", *PRESENTATION], "left").fillna(
            0, ["total_clicks", "n_students", "n_students_passed", "n_students_not_passed"]
        )
    )
    return {
        "mart_cohort_weekly": mart_cohort_weekly,
        "mart_success_benchmark": mart_success_benchmark,
        "mart_material_usage": mart_material_usage,
        "mart_material_summary": mart_material_summary,
    }


def build_feature_snapshot(student_weekly: DataFrame, dims: dict[str, DataFrame]) -> DataFrame:
    """BR5 snapshot at the end of each week w >= 0, cutoff day 7w + 6.

    Features come only from events dated on or before the cutoff (check C8).
    final_result is the label source and date_unregistration only selects who is still
    enrolled at the cutoff; neither is a feature column.
    """
    demographics = dims["dim_student"]
    return (
        student_weekly.filter((F.col("week") >= 0) & F.col("is_registered"))
        .join(demographics, list(ENROLMENT))
        .select(
            *ENROLMENT,
            "week",
            F.col("week_end_day").alias("snapshot_day"),
            F.col("clicks_cum"),
            F.col("active_days_cum"),
            F.col("clicks_week").alias("clicks_last_week"),
            F.col("n_submitted_cum").alias("n_submitted"),
            F.col("avg_score_cum").alias("avg_score"),
            F.col("n_late_cum").alias("n_late"),
            "num_of_prev_attempts",
            "studied_credits",
            "gender",
            "region",
            "highest_education",
            "imd_band",
            "age_band",
            "disability",
            "last_event_day",
            F.col("final_result").isin("Fail", "Withdrawn").cast("int").alias("label_at_risk"),
        )
    )


def main() -> None:
    spark = get_spark("oulad-gold")
    ensure_layer_databases(spark)

    dims = build_dimensions(spark)
    facts = build_facts(spark, dims)
    tables: dict[str, tuple[DataFrame, tuple[str, ...]]] = {
        **{name: (df, ()) for name, df in dims.items()},
        **{name: (df, ()) for name, df in facts.items()},
    }
    tables["fact_student_daily_activity"] = (facts["fact_student_daily_activity"], ("code_module",))

    for name, (df, partition_by) in tables.items():
        print(f"gold.{name}: {overwrite_table(spark, df, 'gold', name, partition_by)} rows")

    # Marts read the facts back from Gold so each is computed once.
    gold_dims = {name: spark.table(f"gold.{name}") for name in dims}
    gold_facts = {name: spark.table(f"gold.{name}") for name in facts}
    student_weekly = build_student_weekly(spark, gold_facts, gold_dims)
    print(f"gold.mart_student_weekly: {overwrite_table(spark, student_weekly, 'gold', 'mart_student_weekly')} rows")
    student_weekly = spark.table("gold.mart_student_weekly")

    marts = build_marts(student_weekly, gold_facts, gold_dims)
    marts["feature_snapshot_weekly"] = build_feature_snapshot(student_weekly, gold_dims)
    for name, df in marts.items():
        print(f"gold.{name}: {overwrite_table(spark, df, 'gold', name)} rows")

    spark.stop()


if __name__ == "__main__":
    main()
