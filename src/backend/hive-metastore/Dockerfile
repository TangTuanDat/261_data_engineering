# Standalone Hive Metastore 3.1.3: the table catalog for the Delta tables.
# Spark 3.5's built-in Hive client (2.3.x) talks to it over Thrift.
FROM apache/hive:3.1.3

ARG POSTGRES_JDBC_VERSION=42.7.8

USER root
# The bundled 9.4 JDBC driver predates SCRAM auth, which Postgres 14+ uses by default.
# The image has no wget/curl, so ADD fetches the replacement.
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/hive/lib/
RUN rm -f /opt/hive/lib/postgresql-9.4.1208.jre7.jar \
 && mkdir -p /data/lakehouse && chmod 777 /data/lakehouse

COPY conf/hive-site.xml /opt/hive/conf/hive-site.xml
COPY entrypoint.sh /opt/oulad/entrypoint.sh
RUN chmod 755 /opt/oulad/entrypoint.sh

ENV SERVICE_NAME=metastore \
    DB_DRIVER=postgres

USER hive
ENTRYPOINT ["/opt/oulad/entrypoint.sh"]
