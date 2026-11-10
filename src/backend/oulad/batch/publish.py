"""Publish batch results that need per-student lookups to Cassandra.

Writes BR5 risk scores from gold.risk_scores to oulad.risk_by_module. Writes are
upserts on the primary key, so rerunning the job is safe.

Run: python3 -m oulad.batch.publish
"""

from oulad.config import settings
from oulad.spark import get_spark


def main() -> None:
    spark = get_spark("oulad-publish")
    scores = spark.table("gold.risk_scores")
    (
        scores.write.format("org.apache.spark.sql.cassandra")
        .options(keyspace=settings.cassandra_keyspace, table="risk_by_module")
        .mode("append")
        .save()
    )
    print(f"cassandra {settings.cassandra_keyspace}.risk_by_module: upserted {scores.count()} rows")
    spark.stop()


if __name__ == "__main__":
    main()
