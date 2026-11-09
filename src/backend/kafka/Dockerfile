# Single-node Kafka in KRaft mode (broker + controller), no ZooKeeper.
FROM apache/kafka:3.9.2

# Fixed cluster id so the data volume stays valid across container recreation.
ENV CLUSTER_ID=oulad-kraft-cluster-01

USER root
RUN mkdir -p /var/lib/kafka/data /mnt/shared/config && chown -R appuser:appuser /var/lib/kafka

# The image's KafkaDockerWrapper prefers files in /mnt/shared/config over its defaults.
COPY server.properties /mnt/shared/config/server.properties
COPY create-topics.sh /opt/oulad/create-topics.sh
RUN chmod 755 /opt/oulad/create-topics.sh

USER appuser
