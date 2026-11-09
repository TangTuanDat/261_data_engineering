"""BR5: train one at-risk model per snapshot week and score the 2014 presentations.

Train on 2013 presentations, test on 2014 (architect.tex). Label: Fail or Withdrawn.
The model is logistic regression over gold.feature_snapshot_weekly. The baseline
ranks students by cumulative clicks alone (fewer clicks, higher risk).

Writes gold.risk_scores (published to Cassandra by oulad.batch.publish) and
gold.model_metrics (AUC-ROC, AUC-PR, precision, recall, recall in the top 10%).

Run: python3 -m oulad.batch.model
"""

import math

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from oulad.delta import overwrite_table
from oulad.spark import ensure_layer_databases, get_spark

MODEL_VERSION = "logreg-v1"
WEEKS = range(0, 13)  # the first quarter of a presentation, when intervention still helps
METRIC_WEEKS = (1, 2, 4, 8)  # result.tex reports these
TOP_SHARE = 0.10

NUMERIC = (
    "clicks_cum", "active_days_cum", "clicks_last_week", "n_submitted", "avg_score", "n_late",
    "num_of_prev_attempts", "studied_credits",
)
CATEGORICAL = ("gender", "region", "highest_education", "imd_band", "age_band", "disability")
LABEL = "label_at_risk"


def _pipeline() -> Pipeline:
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
    encoder = OneHotEncoder(
        inputCols=[f"{c}_idx" for c in CATEGORICAL], outputCols=[f"{c}_vec" for c in CATEGORICAL]
    )
    assembler = VectorAssembler(
        inputCols=[*NUMERIC, "has_score", *[f"{c}_vec" for c in CATEGORICAL]], outputCol="raw_features"
    )
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True)
    lr = LogisticRegression(labelCol=LABEL, featuresCol="features", maxIter=100, regParam=0.01)
    return Pipeline(stages=[*indexers, encoder, assembler, scaler, lr])


def _prepare(df: DataFrame) -> DataFrame:
    """No score yet is its own signal: fill avg_score with 0 and flag it."""
    return (
        df.withColumn("has_score", F.col("avg_score").isNotNull().cast("double"))
        .fillna(0.0, ["avg_score"])
        .fillna("unknown", list(CATEGORICAL))
        .withColumn(LABEL, F.col(LABEL).cast("double"))
    )


def _metrics(scored: DataFrame, score_col: str, model: str, week: int, with_threshold: bool) -> dict:
    """AUCs from the score; precision and recall at 0.5 only for a probability score."""
    rows = scored.select(F.col(score_col).alias("score"), F.col(LABEL).alias("label")).collect()
    roc = BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label", metricName="areaUnderROC")
    pr = BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label", metricName="areaUnderPR")
    sdf = scored.select(F.col(score_col).cast("double").alias("score"), F.col(LABEL).alias("label"))

    ranked = sorted(rows, key=lambda r: r["score"], reverse=True)
    positives = sum(r["label"] for r in rows)
    top = ranked[: math.ceil(len(ranked) * TOP_SHARE)]
    result = {
        "week": week,
        "model": model,
        "n_test": len(rows),
        "positive_rate": positives / len(rows),
        "auc_roc": roc.evaluate(sdf),
        "auc_pr": pr.evaluate(sdf),
        "precision": None,
        "recall": None,
        "recall_top10": sum(r["label"] for r in top) / positives,
        "precision_top10": sum(r["label"] for r in top) / len(top),
    }
    if with_threshold:
        tp = sum(1 for r in rows if r["score"] >= 0.5 and r["label"] == 1)
        flagged = sum(1 for r in rows if r["score"] >= 0.5)
        result["precision"] = tp / flagged if flagged else 0.0
        result["recall"] = tp / positives
    return result


def main() -> None:
    spark = get_spark("oulad-model")
    ensure_layer_databases(spark)
    snapshots = _prepare(spark.table("gold.feature_snapshot_weekly"))
    year = F.substring("code_presentation", 1, 4)

    scores: list[DataFrame] = []
    metrics: list[dict] = []
    for week in WEEKS:
        data = snapshots.filter(F.col("week") == week)
        train, test = data.filter(year == "2013"), data.filter(year == "2014")
        model = _pipeline().fit(train)
        scored = model.transform(test).withColumn("risk_score", vector_to_array("probability")[1]).cache()
        scores.append(
            scored.select(
                "code_module", "code_presentation", "week", "id_student", "risk_score",
                F.lit(MODEL_VERSION).alias("model_version"), "snapshot_day",
            )
        )
        if week in METRIC_WEEKS:
            metrics.append(_metrics(scored, "risk_score", MODEL_VERSION, week, with_threshold=True))
            baseline = scored.withColumn("baseline_score", -F.col("clicks_cum").cast("double"))
            metrics.append(_metrics(baseline, "baseline_score", "baseline-clicks", week, with_threshold=False))
            print(metrics[-2])
            print(metrics[-1])

    all_scores = scores[0]
    for df in scores[1:]:
        all_scores = all_scores.unionByName(df)
    print(f"gold.risk_scores: {overwrite_table(spark, all_scores, 'gold', 'risk_scores')} rows")
    metrics_df = spark.createDataFrame(metrics)
    print(f"gold.model_metrics: {overwrite_table(spark, metrics_df, 'gold', 'model_metrics')} rows")
    spark.stop()


if __name__ == "__main__":
    main()
