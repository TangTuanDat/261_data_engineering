"""SparkSession factory. Delta, Hive Metastore, and Cassandra settings live in spark-defaults.conf."""

from pyspark.sql import SparkSession

from oulad.config import settings

LAYERS = ("bronze", "silver", "gold")


def get_spark(app_name: str) -> SparkSession:
    return SparkSession.builder.appName(app_name).enableHiveSupport().getOrCreate()


def ensure_layer_databases(spark: SparkSession) -> None:
    """One metastore database per medallion layer, each pinned to its own lakehouse directory."""
    for layer in LAYERS:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer} LOCATION '{settings.layer_path(layer)}'")
