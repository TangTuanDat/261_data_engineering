"""Gold: star schema, marts, and feature snapshots (report architect.tex).

Facts: fact_student_daily_activity, fact_assessment_submission, fact_enrollment_outcome.
Dimensions: dim_student, dim_module_presentation, dim_material, dim_assessment, dim_day.
Marts: mart_cohort_weekly, mart_success_benchmark (BR3), mart_material_usage (BR4).
Features: feature_snapshot_weekly (BR5), point-in-time correct.

Run: python3 -m oulad.batch.gold
"""

from oulad.spark import ensure_layer_databases, get_spark


def main() -> None:
    spark = get_spark("oulad-gold")
    ensure_layer_databases(spark)
    raise NotImplementedError("Gold layer not implemented yet")


if __name__ == "__main__":
    main()
