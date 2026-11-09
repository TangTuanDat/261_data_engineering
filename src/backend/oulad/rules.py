"""Business rules shared by the batch and streaming branches.

The streaming job computes BR1 alerts and BR2 statuses with these functions, and the
batch recomputation for check C9 calls the same functions on Silver, so the two
branches can only differ if their input data differs.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from oulad import schemas
from oulad.cleaning import registered_on

ENROLMENT = ("id_student", "code_module", "code_presentation")


def submission_status(
    submitted: Column,
    is_banked: Column,
    date_submitted: Column,
    deadline: Column,
    date_unregistration: Column,
) -> Column:
    """Status of one (enrolment, assessment) pair (architect.tex, fact_assessment_submission).

    Banked results are carried over from an earlier presentation, so they never count
    as on time. A student without a submission who unregistered on or before the
    deadline is 'unregistered', not 'missing'.
    """
    return (
        F.when(submitted & is_banked, schemas.STATUS_BANKED)
        .when(submitted & (date_submitted <= deadline), schemas.STATUS_ON_TIME)
        .when(submitted, schemas.STATUS_LATE)
        .when(
            date_unregistration.isNotNull() & (date_unregistration <= deadline),
            schemas.STATUS_UNREGISTERED,
        )
        .otherwise(schemas.STATUS_MISSING)
    )


def compute_alerts(
    clicks: DataFrame,
    registrations: DataFrame,
    courses: DataFrame,
    day: int,
    inactive_days: int,
    low_activity_ratio: float,
) -> DataFrame:
    """BR1 alerts at the end of simulated day `day` (architect.tex, streaming steps 4-5).

    clicks: rows with the enrolment columns, `date` and `sum_click`, any grain.
    Only enrolments active on `day` in a presentation that is running count, both for
    the alert list and for the module median. A student with no click yet counts as
    last active on day -1, the day before the presentation starts.
    """
    d = F.lit(day)
    active = (
        registrations.join(courses, ["code_module", "code_presentation"])
        .filter(registered_on(d) & (d >= 0) & (d < F.col("module_presentation_length")))
        .select(*ENROLMENT)
    )
    history = (
        clicks.filter(F.col("date") <= day)
        .groupBy(*ENROLMENT)
        .agg(
            F.max("date").alias("last_active"),
            F.sum(F.when(F.col("date") > day - 7, F.col("sum_click")).otherwise(0)).alias("clicks_7d"),
        )
    )
    state = (
        active.join(history, list(ENROLMENT), "left")
        .withColumn("days_inactive", (d - F.coalesce("last_active", F.lit(-1))).cast("int"))
        .withColumn("clicks_7d", F.coalesce("clicks_7d", F.lit(0)).cast("int"))
    )
    medians = state.groupBy("code_module", "code_presentation").agg(
        F.percentile("clicks_7d", 0.5).alias("module_median_7d")
    )
    inactive = F.col("days_inactive") >= inactive_days
    low = F.col("clicks_7d") < F.col("module_median_7d") * low_activity_ratio
    return (
        state.join(medians, ["code_module", "code_presentation"])
        .filter(inactive | low)
        .select(
            "code_module",
            "code_presentation",
            d.alias("sim_day"),
            "id_student",
            "days_inactive",
            "clicks_7d",
            "module_median_7d",
            F.when(inactive & low, "both").when(inactive, "inactive").otherwise("low_activity").alias("reason"),
        )
    )
