#!/usr/bin/env bash
# Creates the replay topics. Run once by the kafka-init service; safe to rerun.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-4}"

# Events are keyed by id_student, so per-student order holds within a partition.
for topic in oulad.vle.clicks oulad.assessment.submissions; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic "$topic" \
    --partitions "$PARTITIONS" --replication-factor 1
done

/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
