"""Bronze: land the seven OULAD CSVs as Delta tables, unchanged.

Every column stays a string so '?' markers and malformed values survive for Silver
to handle. Two lineage columns are added: _source_file and _ingested_at.

Run: python3 -m oulad.batch.bronze
"""

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from oulad.config import settings
from oulad.schemas import SOURCES
from oulad.spark import ensure_layer_databases, get_spark


def main() -> None:
    spark = get_spark("oulad-bronze")
    ensure_layer_databases(spark)

    for name, columns in SOURCES.items():
        schema = StructType([StructField(c, StringType()) for c in columns])
        df = (
            spark.read.option("header", True)
            .option("enforceSchema", False)  # fail if the header does not match SOURCES
            .schema(schema)
            .csv(f"{settings.raw_dir}/{name}.csv")
            .withColumn("_source_file", F.input_file_name())
            .withColumn("_ingested_at", F.current_timestamp())
        )
        table = name.lower()
        path = settings.layer_path("bronze", table)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(path)
        spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.{table} USING DELTA LOCATION '{path}'")
        print(f"bronze.{table}: {spark.table(f'bronze.{table}').count()} rows")

    spark.stop()


if __name__ == "__main__":
    main()
