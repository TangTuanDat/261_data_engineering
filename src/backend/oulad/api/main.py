"""HTTP API for the frontend.

Run: uvicorn oulad.api.main:app --host 0.0.0.0 --port 8000
"""

from fastapi import FastAPI

from oulad.api.db import cassandra_session, spark_sql

app = FastAPI(title="OULAD learning analytics API")


@app.get("/api/health")
def health() -> dict:
    """Report whether each serving backend answers."""
    status = {}
    try:
        cassandra_session().execute("SELECT release_version FROM system.local")
        status["cassandra"] = "ok"
    except Exception as exc:
        status["cassandra"] = f"error: {exc}"
    try:
        spark_sql("SELECT 1")
        status["spark_thrift"] = "ok"
    except Exception as exc:
        status["spark_thrift"] = f"error: {exc}"
    return status


@app.get("/api/catalog")
def catalog() -> dict[str, list[str]]:
    """Tables registered in the Hive Metastore, per medallion layer."""
    layers = {}
    for layer in ("bronze", "silver", "gold"):
        try:
            layers[layer] = [row["tableName"] for row in spark_sql(f"SHOW TABLES IN {layer}")]
        except Exception:
            layers[layer] = []
    return layers
