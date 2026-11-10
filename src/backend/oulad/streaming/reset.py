"""Reset the streaming branch so the replay can start again from day -25.

Stop the streaming services first (docker compose stop spark-streaming replay-producer). This:
  - deletes and recreates the Kafka topics,
  - deletes the streaming checkpoint and the silver.stream_* tables,
  - truncates the Cassandra tables the stream writes (BR1, BR2, sim_clock).
Batch tables (Bronze/Silver/Gold, risk_by_module) are not touched.

Run: python3 -m oulad.streaming.reset
"""

import shutil
import time

from cassandra.cluster import Cluster
from confluent_kafka.admin import AdminClient, NewTopic

from oulad.config import settings
from oulad.spark import get_spark
from oulad.streaming.alerts import CHECKPOINT

STREAM_TABLES = ("stream_vle_events", "stream_submission_events", "stream_student_vle")
CASSANDRA_TABLES = ("alerts_by_module", "activity_by_enrolment", "submission_status_by_assessment", "sim_clock")
# Partition counts match kafka/create-topics.sh.
TOPICS = {settings.topic_vle_clicks: 4, settings.topic_submissions: 4, settings.topic_clock: 1}


def reset_kafka() -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    existing = set(admin.list_topics(timeout=10).topics)
    for future in admin.delete_topics([t for t in TOPICS if t in existing]).values():
        future.result()
    # Topic deletion is asynchronous; wait until the names are free.
    while set(TOPICS) & set(admin.list_topics(timeout=10).topics):
        time.sleep(1)
    new = [NewTopic(t, num_partitions=n, replication_factor=1) for t, n in TOPICS.items()]
    for future in admin.create_topics(new).values():
        future.result()
    print(f"kafka: recreated {', '.join(TOPICS)}")


def reset_lakehouse() -> None:
    spark = get_spark("oulad-streaming-reset")
    for table in STREAM_TABLES:
        spark.sql(f"DROP TABLE IF EXISTS silver.{table}")
        shutil.rmtree(settings.layer_path("silver", table), ignore_errors=True)
    shutil.rmtree(CHECKPOINT, ignore_errors=True)
    spark.stop()
    print(f"lakehouse: dropped silver.{', silver.'.join(STREAM_TABLES)} and the checkpoint")


def reset_cassandra() -> None:
    session = Cluster([settings.cassandra_host]).connect(settings.cassandra_keyspace)
    for table in CASSANDRA_TABLES:
        session.execute(f"TRUNCATE {table}")
    print(f"cassandra: truncated {', '.join(CASSANDRA_TABLES)}")


def main() -> None:
    reset_kafka()
    reset_lakehouse()
    reset_cassandra()


if __name__ == "__main__":
    main()
