# Relational backing store for the Hive Metastore (table names, schemas, locations).
FROM postgres:16.11-alpine

ENV POSTGRES_DB=metastore \
    POSTGRES_USER=hive
# POSTGRES_PASSWORD is supplied by docker-compose.yml.
