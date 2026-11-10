"""Write helpers for the Delta tables registered in the Hive Metastore."""

from collections.abc import Sequence

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from oulad.config import settings


def _register(spark: SparkSession, layer: str, table: str) -> int:
    path = settings.layer_path(layer, table)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {layer}.{table} USING DELTA LOCATION '{path}'")
    return spark.table(f"{layer}.{table}").count()


def overwrite_table(
    spark: SparkSession, df: DataFrame, layer: str, table: str, partition_by: Sequence[str] = ()
) -> int:
    """Replace a table's contents. Used for Gold, which is rebuilt from Silver on every run."""
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", True)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(settings.layer_path(layer, table))
    return _register(spark, layer, table)


def merge_table(
    spark: SparkSession,
    df: DataFrame,
    layer: str,
    table: str,
    keys: Sequence[str],
    partition_by: Sequence[str] = (),
) -> int:
    """Upsert df into a table on its natural key and delete target rows missing from df.

    The first run creates the table. Rerunning with the same input changes nothing,
    and a duplicate key in df fails the MERGE instead of writing duplicates (check C3).
    """
    path = settings.layer_path(layer, table)
    if not DeltaTable.isDeltaTable(spark, path):
        return overwrite_table(spark, df, layer, table, partition_by)
    condition = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
    )
    return _register(spark, layer, table)
