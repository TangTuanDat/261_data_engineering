"""SparkSession factory. Delta, Hive Metastore, and Cassandra settings live in spark-defaults.conf."""

import socket
import threading
import time

from pyspark.sql import SparkSession

from oulad.config import settings

LAYERS = ("bronze", "silver", "gold")


def get_spark(app_name: str) -> SparkSession:
    builder = SparkSession.builder.appName(app_name).enableHiveSupport()
    if settings.spark_master:
        # Standalone cluster: executors run in the spark-worker containers and must reach
        # this driver by IP (compose run containers have no DNS name).
        builder = (
            builder.master(settings.spark_master)
            .config("spark.driver.host", socket.gethostbyname(socket.gethostname()))
            .config("spark.executor.memory", settings.spark_executor_memory)
        )
    spark = builder.getOrCreate()
    if settings.stall_watchdog:
        _start_stall_watchdog(spark)
    return spark


def ensure_layer_databases(spark: SparkSession) -> None:
    """One metastore database per medallion layer, each pinned to its own lakehouse directory."""
    for layer in LAYERS:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer} LOCATION '{settings.layer_path(layer)}'")


def _start_stall_watchdog(spark: SparkSession) -> None:
    """Cancel all jobs when Spark stops making progress, so a hung job fails instead of waiting forever.

    Development aid, enabled with SPARK_STALL_WATCHDOG=1; demo runs leave it off. Two signs of a hang, checked every 5 s:
      - idle: a stage has tasks left but none running for settings.stall_idle_seconds
        (the scheduler stopped launching tasks);
      - no progress: stages are active but no task finished for settings.stall_seconds.
    Cancelling makes the running action raise, so the job exits non-zero and a
    streaming query stops; spark-streaming then restarts from its checkpoint.
    """
    tracker = spark.sparkContext.statusTracker()

    def watch() -> None:
        idle_since: dict[int, float] = {}
        last_done, last_progress = -1, time.monotonic()
        while True:
            time.sleep(5)
            now = time.monotonic()
            stages = [s for s in map(tracker.getStageInfo, tracker.getActiveStageIds()) if s is not None]
            done = sum(s.numCompletedTasks for s in stages)
            if not stages or done != last_done:
                last_done, last_progress = done, now
            idle = {
                s.stageId: idle_since.get(s.stageId, now)
                for s in stages
                if s.numActiveTasks == 0 and s.numCompletedTasks < s.numTasks
            }
            idle_since = idle
            stuck = [sid for sid, since in idle.items() if now - since >= settings.stall_idle_seconds]
            if stuck or (stages and now - last_progress >= settings.stall_seconds):
                detail = ", ".join(
                    f"stage {s.stageId} '{s.name}' {s.numCompletedTasks}/{s.numTasks} done, "
                    f"{s.numActiveTasks} running" for s in stages
                )
                reason = "tasks left but none running" if stuck else "no task finished"
                print(f"WATCHDOG: Spark looks hung ({reason}): {detail}. Cancelling all jobs.", flush=True)
                spark.sparkContext.cancelAllJobs()
                idle_since, last_progress = {}, now

    threading.Thread(target=watch, name="stall-watchdog", daemon=True).start()
