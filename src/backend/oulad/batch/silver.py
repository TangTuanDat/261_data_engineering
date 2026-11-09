"""Silver: typed, validated, de-duplicated tables built from Bronze.

Applies the quality rules in report data.tex (missing markers, duplicate click rows,
clicks after unregistration, banked assessments, imputed deadlines) through
oulad.cleaning, so the streaming job reuses the same rules.

Run: python3 -m oulad.batch.silver
"""

from oulad.spark import ensure_layer_databases, get_spark


def main() -> None:
    spark = get_spark("oulad-silver")
    ensure_layer_databases(spark)
    raise NotImplementedError("Silver layer not implemented yet")


if __name__ == "__main__":
    main()
