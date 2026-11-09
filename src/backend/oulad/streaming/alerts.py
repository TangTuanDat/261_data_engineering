"""Structured Streaming job for BR1 (inactivity alerts) and BR2 (submission status).

Per micro-batch (report architect.tex): parse Kafka JSON, apply oulad.cleaning,
2-day watermark on event time, aggregate clicks per (student, module, presentation, day),
then upsert into Cassandra (activity_by_enrolment, alerts_by_module,
submission_status_by_assessment) and append daily activity to Silver via foreachBatch.

Run: python3 -m oulad.streaming.alerts
"""

from oulad.spark import get_spark


def main() -> None:
    spark = get_spark("oulad-streaming-alerts")
    raise NotImplementedError("Streaming alerts job not implemented yet")


if __name__ == "__main__":
    main()
