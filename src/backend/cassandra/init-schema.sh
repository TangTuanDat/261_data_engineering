#!/usr/bin/env bash
# Applies schema.cql once Cassandra accepts CQL. Run by the cassandra-init service; idempotent.
set -euo pipefail

HOST="${CASSANDRA_HOST:-cassandra}"

until cqlsh "$HOST" -e 'DESCRIBE KEYSPACES' >/dev/null 2>&1; do
  echo "waiting for cassandra at $HOST..."
  sleep 5
done

cqlsh "$HOST" -f /opt/oulad/schema.cql
cqlsh "$HOST" -e 'DESCRIBE KEYSPACE oulad'
