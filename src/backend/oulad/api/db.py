"""Clients for the two serving paths: Cassandra (BR1, BR2, BR5) and Spark SQL over Gold (BR3, BR4, BR6)."""

from functools import lru_cache

from cassandra.cluster import Cluster, Session
from pyhive import hive

from oulad.config import settings


@lru_cache(maxsize=1)
def cassandra_session() -> Session:
    cluster = Cluster([settings.cassandra_host])
    return cluster.connect(settings.cassandra_keyspace)


def spark_sql(query: str, params: dict | None = None) -> list[dict]:
    """Run a query on the Spark Thrift Server and return rows as dicts."""
    with hive.connect(host=settings.thrift_host, port=settings.thrift_port, username="api") as conn:
        cursor = conn.cursor()
        cursor.execute(query, params)
        columns = [d[0].split(".")[-1] for d in cursor.description or []]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
