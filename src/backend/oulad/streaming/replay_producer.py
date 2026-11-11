"""Replay studentVle and studentAssessment into Kafka, one simulated day at a time.

Events are JSON, keyed by id_student, sent to settings.topic_vle_clicks and
settings.topic_submissions. Values are the raw Bronze strings, so the streaming job
applies the same cleaning as Silver. Each event carries:
  kind        'click' | 'submission' | 'clock'
  event_id    stable across replays: identical source rows are numbered 1..k
  event_time  settings.sim_epoch + date days (for the watermark)
  gen_ts      wall-clock send time in epoch ms (event-time latency, result.tex)

After each simulated day the producer flushes, sends one clock event for that day
to settings.topic_clock, and sleeps settings.replay_seconds_per_day. The clock event
also counts the day's click events per class ("AAA/2013J": n), so a consumer that reads
the partitions out of order can tell when it has all of a day's clicks (oulad.flink).

The default window is day -25 to settings.replay_to_day (60). A window can continue
an earlier one (--from-day 41 after --to-day 40): each day is sent exactly once.

Run: python3 -m oulad.streaming.replay_producer [--from-day D] [--to-day D]
     [--seconds-per-day S] [--rate EVENTS_PER_SECOND]
"""

import argparse
import json
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

from confluent_kafka import Producer
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from oulad.config import settings
from oulad.schemas import SOURCES
from oulad.spark import get_spark

FIRST_DAY, LAST_DAY = -25, 269


def _with_event_id(df: DataFrame, kind: str, columns: tuple[str, ...]) -> DataFrame:
    """Number identical rows 1..k; (kind, row values, k) then names one source row."""
    w = Window.partitionBy(*columns).orderBy(F.lit(1))
    return df.withColumn(
        "event_id",
        F.concat_ws(":", F.lit(kind), F.sha1(F.concat_ws("|", *columns)).substr(1, 16), F.row_number().over(w)),
    )


def _event_time(day: int) -> str:
    epoch = datetime.combine(date.fromisoformat(settings.sim_epoch), datetime.min.time(), timezone.utc)
    return (epoch + timedelta(days=day)).isoformat()


class Sender:
    def __init__(self, rate: float | None) -> None:
        self.producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap,
            "linger.ms": 20,
            "queue.buffering.max.messages": 500_000,
        })
        self.rate = rate
        self.sent = 0
        self.started = time.monotonic()

    def send(self, topic: str, key: str, event: dict) -> None:
        event["gen_ts"] = int(time.time() * 1000)
        payload = json.dumps(event, separators=(",", ":"))
        while True:
            try:
                self.producer.produce(topic, key=key, value=payload)
                break
            except BufferError:
                self.producer.poll(0.1)
        self.sent += 1
        if self.sent % 10_000 == 0:
            self.producer.poll(0)
            if self.rate:  # fixed input rate for throughput benchmarks
                ahead = self.sent / self.rate - (time.monotonic() - self.started)
                if ahead > 0:
                    time.sleep(ahead)

    def flush(self) -> None:
        self.producer.flush()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--from-day", type=int, default=FIRST_DAY)
    parser.add_argument("--to-day", type=int, default=min(settings.replay_to_day, LAST_DAY))
    parser.add_argument("--seconds-per-day", type=float, default=settings.replay_seconds_per_day)
    parser.add_argument("--rate", type=float, help="events per second; disables the per-day sleep")
    args = parser.parse_args()

    spark = get_spark("oulad-replay-producer")
    day = F.col("date").cast("int")
    clicks_cols = SOURCES["studentVle"]
    clicks = (
        _with_event_id(spark.table("bronze.studentvle").select(*clicks_cols), "click", clicks_cols)
        .withColumn("day", day)
        .filter(F.col("day").between(args.from_day, args.to_day))
        .orderBy("day")
    )
    sub_cols = SOURCES["studentAssessment"]
    submissions = (
        _with_event_id(spark.table("bronze.studentassessment").select(*sub_cols), "submission", sub_cols)
        .join(
            spark.table("bronze.assessments").select("id_assessment", "code_module", "code_presentation"),
            "id_assessment",
        )
        .withColumn("day", F.col("date_submitted").cast("int"))
    )
    # Submissions are small (~174k rows): group them by day in memory. Submissions dated
    # before day -25 are sent on day -25; those after --to-day have not happened yet.
    subs_by_day: dict[int, list[dict]] = defaultdict(list)
    for row in submissions.toLocalIterator():
        d = max(row["day"] if row["day"] is not None else FIRST_DAY, FIRST_DAY)
        if args.from_day <= d <= args.to_day:
            subs_by_day[d].append(row.asDict())

    sender = Sender(args.rate)
    pacing = 0.0 if args.rate else args.seconds_per_day
    click_rows = clicks.toLocalIterator(prefetchPartitions=True)
    pending = next(click_rows, None)

    for d in range(args.from_day, args.to_day + 1):
        tick = time.monotonic()
        event_time = _event_time(d)
        n_clicks = 0
        per_class: dict[str, int] = defaultdict(int)
        while pending is not None and pending["day"] == d:
            event = {c: pending[c] for c in clicks_cols}
            event.update(kind="click", event_id=pending["event_id"], event_time=event_time)
            sender.send(settings.topic_vle_clicks, pending["id_student"], event)
            n_clicks += 1
            per_class[f"{pending['code_module']}/{pending['code_presentation']}"] += 1
            pending = next(click_rows, None)
        for row in subs_by_day.get(d, []):
            event = {c: row[c] for c in (*sub_cols, "code_module", "code_presentation")}
            event.update(kind="submission", event_id=row["event_id"], event_time=event_time)
            sender.send(settings.topic_submissions, row["id_student"], event)
        sender.flush()
        sender.send(settings.topic_clock, "clock", {
            "kind": "clock", "event_id": f"clock:{d}", "date": str(d), "event_time": event_time,
            "counts": per_class,
        })
        sender.flush()
        print(f"day {d}: {n_clicks} clicks, {len(subs_by_day.get(d, []))} submissions", flush=True)
        time.sleep(max(0.0, pacing - (time.monotonic() - tick)))

    print(f"replay done: {sender.sent} events")
    spark.stop()


if __name__ == "__main__":
    main()
