# Phương án A of the streaming benchmark: the BR1 alert job on PyFlink (oulad.flink).
# Build context: src/backend (so the oulad package can be copied in).
FROM flink:1.20.1-scala_2.12-java11

ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20

USER root

# PyFlink runs the job in a local mini-cluster inside this container.
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s /usr/bin/python3 /usr/bin/python

COPY flink/requirements.txt /tmp/requirements.txt
# Pure-Python Cassandra driver: no compiler in the image.
RUN CASS_DRIVER_NO_CYTHON=1 pip3 install --no-cache-dir -r /tmp/requirements.txt

RUN wget -q -P /opt/flink/usrlib \
    "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"

COPY oulad/ /opt/backend/oulad/

ENV PYTHONPATH=/opt/backend
WORKDIR /opt/backend
USER flink
