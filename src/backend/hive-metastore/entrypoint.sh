#!/bin/bash
# The stock /entrypoint.sh runs `schematool -initSchema` on every start and exits
# when the schema already exists. Initialise only when the database is empty.
set -euo pipefail

: "${METASTORE_DB_PASSWORD:?METASTORE_DB_PASSWORD must be set}"
export SERVICE_OPTS="${SERVICE_OPTS:-} -Djavax.jdo.option.ConnectionPassword=${METASTORE_DB_PASSWORD}"
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:-} ${SERVICE_OPTS}"

if "$HIVE_HOME/bin/schematool" -dbType "$DB_DRIVER" -info >/dev/null 2>&1; then
  echo "Metastore schema found; skipping init."
  export IS_RESUME=true
else
  echo "No metastore schema; it will be initialised."
  export IS_RESUME=false
fi

exec /entrypoint.sh
