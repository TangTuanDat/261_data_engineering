# Spark 3.5 runtime for batch jobs, Structured Streaming, and the Thrift Server.
# Build context: src/backend (so the oulad package can be copied in).
FROM apache/spark:3.5.9-scala2.12-java17-python3-ubuntu

ARG DELTA_VERSION=3.3.3
ARG SPARK_VERSION=3.5.9
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG CASSANDRA_CONNECTOR_VERSION=3.5.1

USER root

# Connector jars go straight into $SPARK_HOME/jars so nothing is resolved at runtime.
RUN set -eux; \
    M=https://repo1.maven.org/maven2; \
    cd "${SPARK_HOME}/jars"; \
    for path in \
      "io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar" \
      "io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
      "org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar" \
      "org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar" \
      "org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
      "com/datastax/spark/spark-cassandra-connector-assembly_2.12/${CASSANDRA_CONNECTOR_VERSION}/spark-cassandra-connector-assembly_2.12-${CASSANDRA_CONNECTOR_VERSION}.jar"; \
    do wget -q "${M}/${path}"; done

# pyspark comes from $SPARK_HOME/python, so delta-spark is installed without its pyspark dependency.
COPY spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && pip install --no-cache-dir --no-deps "delta-spark==${DELTA_VERSION}"

COPY spark/conf/ ${SPARK_HOME}/conf/

# Shared lakehouse volume: Bronze/Silver/Gold tables and streaming checkpoints.
# 777 so the Hive Metastore (different uid) can create database directories in the same volume.
RUN mkdir -p /data/lakehouse /data/raw && chmod 777 /data/lakehouse

COPY oulad/ /opt/backend/oulad/

ENV PYTHONPATH=/opt/backend:${SPARK_HOME}/python:${SPARK_HOME}/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    SPARK_NO_DAEMONIZE=true

WORKDIR /opt/backend
USER spark
