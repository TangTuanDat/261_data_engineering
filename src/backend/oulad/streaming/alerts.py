"""Structured Streaming job for BR1 (inactivity alerts) and BR2 (submission status).

One query reads the click, submission, and clock topics. Per micro-batch
(report architect.tex):
  1. Parse the JSON, cast it with oulad.cleaning (the Silver rules), and drop events
     more than settings.watermark late or already seen (dropDuplicatesWithinWatermark
     on the producer's stable event_id).
  2. Append the events to silver.stream_vle_events and silver.stream_submission_events.
     The append is idempotent per batch id (Delta txnAppId/txnVersion).
  3. Recompute the touched days of silver.stream_student_vle with
     cleaning.dedupe_daily_clicks and upsert daily activity into Cassandra.
  4. Upsert each submission's status into Cassandra.
  5. For each clock event (simulated day d is complete): compute BR1 alerts for d with
     rules.compute_alerts, and mark students without a submission for assessments due
     on d as missing or unregistered.

Every Cassandra write is an upsert on the primary key, and every Delta write is
idempotent per batch, so reprocessing a micro-batch after a failure gives the same
state (check C9).

Run: python3 -m oulad.streaming.alerts
"""

import time
from contextlib import contextmanager

from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from oulad import cleaning, rules
from oulad.config import settings
from oulad.schemas import SOURCES, STATUS_MISSING, STATUS_UNREGISTERED
from oulad.spark import ensure_layer_databases, get_spark

APP_ID = "oulad-streaming-alerts"
CHECKPOINT = f"{settings.checkpoint_dir}/alerts"
EVENT_FIELDS = sorted(
    {*SOURCES["studentVle"], *SOURCES["studentAssessment"], "kind", "event_id", "event_time", "gen_ts"}
)
EVENT_SCHEMA = StructType([StructField(c, StringType()) for c in EVENT_FIELDS])


def _cassandra_write(df: DataFrame, table: str) -> None:
    (
        df.write.format("org.apache.spark.sql.cassandra")
        .options(keyspace=settings.cassandra_keyspace, table=table)
        .mode("append")
        .save()
    )


def _append_once(df: DataFrame, table: str, batch_id: int, partition_by: tuple[str, ...]) -> None:
    """Append unless this batch id was already committed to the table."""
    path = settings.layer_path("silver", table)
    (
        df.write.format("delta").mode("append")
        .option("txnAppId", f"{APP_ID}:{table}").option("txnVersion", batch_id)
        .partitionBy(*partition_by)
        .save(path)
    )
    df.sparkSession.sql(f"CREATE TABLE IF NOT EXISTS silver.{table} USING DELTA LOCATION '{path}'")


class BatchWriter:
    """foreachBatch callback. Holds the reference tables and a Cassandra session."""

    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark
        self.registrations = spark.table("silver.student_registration").cache()
        self.courses = spark.table("silver.courses").cache()
        self.assessments = spark.table("silver.assessments").select(
            "id_assessment", "code_module", "code_presentation", F.col("date").alias("deadline")
        ).cache()
        self.session = Cluster([settings.cassandra_host]).connect(settings.cassandra_keyspace)
        self.delete_status = self.session.prepare(
            "DELETE FROM submission_status_by_assessment WHERE id_assessment = ? AND status = ? AND id_student = ?"
        )
        self.set_clock = self.session.prepare(
            "INSERT INTO sim_clock (name, sim_day, updated_at) VALUES ('stream', ?, toTimestamp(now()))"
        )

    @contextmanager
    def _timed(self, step: str):
        start = time.monotonic()
        yield
        self.timings[step] = self.timings.get(step, 0.0) + time.monotonic() - start

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        self.timings: dict[str, float] = {}
        started = time.monotonic()
        batch.persist()
        clicks, _ = cleaning.cast_typed(batch.filter(F.col("kind") == "click"), "studentVle", ("event_id", "gen_ts"))
        subs, _ = cleaning.cast_typed(
            batch.filter(F.col("kind") == "submission"), "studentAssessment",
            ("code_module", "code_presentation", "event_id", "gen_ts"),
        )
        days = [r["d"] for r in batch.filter(F.col("kind") == "clock").select(F.col("date").cast("int").alias("d")).distinct().collect()]

        click_days = [r["date"] for r in clicks.select("date").distinct().collect()]
        if click_days:
            with self._timed("append_clicks"):
                _append_once(clicks, "stream_vle_events", batch_id, ("date",))
            self._refresh_daily(click_days)
        if not subs.isEmpty():
            with self._timed("submissions"):
                _append_once(subs, "stream_submission_events", batch_id, ())
                self._write_submissions(subs)
        if days:
            with self._timed("close_days"):
                self._close_days(sorted(days))
        batch.unpersist()
        steps = " ".join(f"{k}={v:.1f}s" for k, v in self.timings.items())
        print(f"batch {batch_id}: {time.monotonic() - started:.1f}s days={sorted(days)} {steps}", flush=True)

    def _refresh_daily(self, click_days: list[int]) -> None:
        """Rebuild the touched days of stream_student_vle from the event log."""
        events = self.spark.table("silver.stream_vle_events").filter(F.col("date").isin(click_days))
        daily = cleaning.with_week(cleaning.dedupe_daily_clicks(events.select(*SOURCES["studentVle"])))
        path = settings.layer_path("silver", "stream_student_vle")
        condition = f"date IN ({','.join(str(d) for d in click_days)})"
        with self._timed("refresh_silver"):
            if DeltaTable.isDeltaTable(self.spark, path):
                daily.write.format("delta").mode("overwrite").option("replaceWhere", condition).save(path)
            else:
                daily.write.format("delta").partitionBy("date").save(path)
                self.spark.sql(f"CREATE TABLE IF NOT EXISTS silver.stream_student_vle USING DELTA LOCATION '{path}'")

        activity = (
            self.spark.read.format("delta").load(path).filter(condition)
            .groupBy(*rules.ENROLMENT, F.col("date").alias("sim_day"))
            .agg(F.sum("sum_click").cast("int").alias("sum_click"), F.countDistinct("id_site").cast("int").alias("n_materials"))
            .withColumn("updated_at", F.current_timestamp())
        )
        with self._timed("activity_cassandra"):
            _cassandra_write(activity, "activity_by_enrolment")

    def _write_submissions(self, subs: DataFrame) -> None:
        statuses = (
            subs.join(self.assessments, ["id_assessment", "code_module", "code_presentation"])
            .join(self.registrations, list(rules.ENROLMENT), "left")
            .select(
                "id_assessment",
                rules.submission_status(
                    F.lit(True), F.col("is_banked") == 1, F.col("date_submitted"), F.col("deadline"),
                    F.col("date_unregistration"),
                ).alias("status"),
                "id_student", "code_module", "code_presentation", "deadline", "date_submitted", "score",
                F.current_timestamp().alias("updated_at"),
            )
            .cache()
        )
        _cassandra_write(statuses, "submission_status_by_assessment")
        # A late submission replaces the 'missing' row written when the deadline passed.
        keys = statuses.select("id_assessment", "id_student").collect()
        execute_concurrent_with_args(
            self.session, self.delete_status,
            [(r["id_assessment"], status, r["id_student"]) for r in keys for status in (STATUS_MISSING, STATUS_UNREGISTERED)],
            concurrency=64,
        )
        statuses.unpersist()

    def _close_days(self, days: list[int]) -> None:
        """Close each day in order. The inputs are read and cached once for all of them."""
        daily = (
            self.spark.table("silver.stream_student_vle").filter(F.col("date") <= max(days))
            .groupBy(*rules.ENROLMENT, "date").agg(F.sum("sum_click").alias("sum_click"))
            if self.spark.catalog.tableExists("silver.stream_student_vle")
            else self.spark.createDataFrame([], "id_student int, code_module string, code_presentation string, date int, sum_click int")
        ).cache()
        submitted = (
            self.spark.table("silver.stream_submission_events").select("id_assessment", "id_student")
            if self.spark.catalog.tableExists("silver.stream_submission_events")
            else self.spark.createDataFrame([], "id_assessment int, id_student int")
        ).cache()
        for d in days:
            self._close_day(d, daily, submitted)
        daily.unpersist()
        submitted.unpersist()

    def _close_day(self, d: int, daily: DataFrame, submitted: DataFrame) -> None:
        alerts = rules.compute_alerts(
            daily, self.registrations, self.courses, d,
            settings.alert_inactive_days, settings.alert_low_activity_ratio,
        ).withColumn("updated_at", F.current_timestamp())
        _cassandra_write(alerts, "alerts_by_module")

        due = self.assessments.filter(F.col("deadline") == d)
        if not due.isEmpty():
            missing = (
                due.join(self.registrations, ["code_module", "code_presentation"])
                .join(submitted, ["id_assessment", "id_student"], "left_anti")
                .select(
                    "id_assessment",
                    rules.submission_status(
                        F.lit(False), F.lit(False), F.lit(None).cast("int"), F.col("deadline"), F.col("date_unregistration")
                    ).alias("status"),
                    "id_student", "code_module", "code_presentation", "deadline",
                    F.current_timestamp().alias("updated_at"),
                )
            )
            _cassandra_write(missing, "submission_status_by_assessment")
        self.session.execute(self.set_clock, (d,))
        print(f"closed sim day {d}", flush=True)


def main() -> None:
    spark = get_spark(APP_ID)
    ensure_layer_databases(spark)
    # Keep the dedupe state (one key per event_id) off the JVM heap. The default store
    # holds it in heap, and a catch-up batch after downtime adds millions of keys at once.
    # The provider is fixed by the checkpoint: changing it needs oulad.streaming.reset.
    spark.conf.set(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    )
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", ",".join([settings.topic_vle_clicks, settings.topic_submissions, settings.topic_clock]))
        .option("startingOffsets", "earliest")
        .load()
    )
    events = (
        raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withWatermark("event_time", settings.watermark)
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    query = (
        events.writeStream.foreachBatch(BatchWriter(spark))
        .option("checkpointLocation", CHECKPOINT)
        .queryName(APP_ID)
        .start()
    )
    # Log input rows and watermark drops per batch; any drop during a replay is a bug.
    last = None
    while query.isActive:
        query.awaitTermination(5)
        progress = query.lastProgress
        if progress and progress["batchId"] != last:
            last = progress["batchId"]
            dropped = sum(op.get("numRowsDroppedByWatermark", 0) for op in progress.get("stateOperators", []))
            print(
                f"progress batch {last}: input={progress['numInputRows']} dropped_by_watermark={dropped} "
                f"watermark={progress.get('eventTime', {}).get('watermark')}",
                flush=True,
            )
    query.awaitTermination()


if __name__ == "__main__":
    main()
