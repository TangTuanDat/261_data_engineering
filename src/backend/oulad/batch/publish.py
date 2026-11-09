"""Publish batch results that need per-student lookups to Cassandra.

Writes BR5 risk scores to oulad.risk_by_module. Writes are upserts on the
primary key, so rerunning the job is safe.

Run: python3 -m oulad.batch.publish
"""

from oulad.spark import get_spark


def main() -> None:
    spark = get_spark("oulad-publish")
    raise NotImplementedError("Cassandra publish not implemented yet")


if __name__ == "__main__":
    main()
