"""Phương án A: BR1 inactivity alerts on Flink, from the same Kafka replay as the Spark job.

Reads the click and clock topics, keys every event by class (module presentation),
and closes simulated days in a KeyedProcessFunction, record at a time:
  - A click adds its sum_click to (student, day). Clicks are deduplicated on the
    producer's event_id while their day is open.
  - The clock event of day d lists how many click events each class got that day.
    A class closes d once it has seen that many distinct events and every earlier
    day is closed, so partitions read out of order cannot close a day early.
  - Closing d applies the same rule as rules.compute_alerts (enrolments active on d,
    days since the last click, clicks in the last 7 days against the class median)
    and writes the alerts to Cassandra table alerts_by_module_flink.

The per-class state lives in operator memory, not in Flink's checkpointed state: the
benchmark measures failure-free runs, so this is a best case for Flink. BR2 stays on
the Spark job. Check C10 compares the alerts with the batch recomputation from Silver.

Run: python3 -m oulad.flink.alerts [--parallelism 4]
"""

import argparse
import csv
import json
import statistics
from collections import defaultdict

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import KeyedProcessFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource

from oulad.config import settings

KAFKA_JAR = "file:///opt/flink/usrlib/flink-sql-connector-kafka-3.3.0-1.20.jar"
FIRST_DAY = -25
# Records between operators: (class, kind, day, event_id or expected count, id_student, sum_click).
RECORD = Types.TUPLE([Types.STRING(), Types.STRING(), Types.INT(), Types.STRING(), Types.INT(), Types.INT()])


def _int(value: str | None) -> int | None:
    """cleaning.missing_to_null + cast to int."""
    value = (value or "").strip()
    return None if value in ("", "?") else int(value)


def load_classes() -> tuple[dict[str, int], dict[str, list[tuple[int, int | None, int | None]]]]:
    """Presentation lengths and (id_student, date_registration, date_unregistration) per class."""
    with open(f"{settings.raw_dir}/courses.csv", newline="") as f:
        lengths = {f"{r['code_module']}/{r['code_presentation']}": int(r["module_presentation_length"]) for r in csv.DictReader(f)}
    enrolments = defaultdict(list)
    with open(f"{settings.raw_dir}/studentRegistration.csv", newline="") as f:
        for r in csv.DictReader(f):
            enrolments[f"{r['code_module']}/{r['code_presentation']}"].append(
                (int(r["id_student"]), _int(r["date_registration"]), _int(r["date_unregistration"]))
            )
    return lengths, enrolments


def to_records(value: str):
    """Parse one Kafka message. A clock event fans out to one close record per class."""
    event = json.loads(value)
    if event["kind"] == "click":
        yield (f"{event['code_module']}/{event['code_presentation']}", "click", _int(event["date"]),
               event["event_id"], _int(event["id_student"]), _int(event["sum_click"]))
    elif event["kind"] == "clock":
        counts = event.get("counts", {})
        for cls in CLASSES:
            yield (cls, "clock", _int(event["date"]), str(counts.get(cls, 0)), 0, 0)


class CloseDays(KeyedProcessFunction):
    """Per-class state and the day-closing rule; one key per module presentation."""

    def open(self, runtime_context: RuntimeContext) -> None:
        from cassandra.cluster import Cluster

        self.lengths, self.enrolments = load_classes()
        self.state: dict[str, dict] = {}
        self.session = Cluster([settings.cassandra_host]).connect(settings.cassandra_keyspace)
        self.insert = self.session.prepare(
            "INSERT INTO alerts_by_module_flink (code_module, code_presentation, sim_day, id_student, days_inactive, "
            "clicks_7d, module_median_7d, reason, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()))"
        )

    def _class(self, cls: str) -> dict:
        if cls not in self.state:
            self.state[cls] = {
                "closed": FIRST_DAY - 1,          # last closed day
                "expected": {},                   # day -> click events announced by the clock
                "seen": defaultdict(set),         # open day -> event ids received
                "clicks": defaultdict(lambda: defaultdict(int)),  # day -> student -> sum_click
                "last_active": {},                # student -> last day with a click
            }
        return self.state[cls]

    def process_element(self, value, ctx: KeyedProcessFunction.Context):
        cls, kind, day, payload, student, clicks = value
        s = self._class(cls)
        if kind == "click":
            if day <= s["closed"] or payload in s["seen"][day]:
                return  # duplicate
            s["seen"][day].add(payload)
            s["clicks"][day][student] += clicks
        else:
            s["expected"][day] = int(payload)
        while (d := s["closed"] + 1) in s["expected"] and len(s["seen"].get(d, ())) == s["expected"][d]:
            self._close(cls, s, d)

    def _close(self, cls: str, s: dict, d: int) -> None:
        for student in s["clicks"].get(d, {}):
            s["last_active"][student] = d
        s["closed"] = d
        s["seen"].pop(d, None)
        s["expected"].pop(d, None)
        s["clicks"].pop(d - 7, None)  # only the last 7 days are needed from now on

        if not 0 <= d < self.lengths[cls]:
            return
        active = [
            student for student, reg, unreg in self.enrolments[cls]
            if (reg is None or reg <= d) and (unreg is None or unreg > d)
        ]
        if not active:
            return
        week = [s["clicks"].get(day, {}) for day in range(d - 6, d + 1)]
        clicks_7d = {student: sum(w.get(student, 0) for w in week) for student in active}
        median = float(statistics.median(clicks_7d.values()))
        module, presentation = cls.split("/")
        rows = []
        for student in active:
            days_inactive = d - s["last_active"].get(student, -1)
            inactive = days_inactive >= settings.alert_inactive_days
            low = clicks_7d[student] < median * settings.alert_low_activity_ratio
            if inactive or low:
                reason = "both" if inactive and low else "inactive" if inactive else "low_activity"
                rows.append((module, presentation, d, student, days_inactive, clicks_7d[student], median, reason))
        from cassandra.concurrent import execute_concurrent_with_args

        execute_concurrent_with_args(self.session, self.insert, rows, concurrency=64)
        if d % 10 == 0:
            print(f"{cls}: closed day {d}, {len(rows)} alerts", flush=True)


lengths, _ = load_classes()
CLASSES = sorted(lengths)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--parallelism", type=int, default=4)
    parser.add_argument("--group", default="oulad-flink-alerts", help="Kafka consumer group id")
    args = parser.parse_args()

    env = StreamExecutionEnvironment.get_execution_environment()
    env.add_jars(KAFKA_JAR)
    env.set_parallelism(args.parallelism)
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(settings.kafka_bootstrap)
        .set_topics(settings.topic_vle_clicks, settings.topic_clock)
        .set_group_id(args.group)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka")
        .flat_map(to_records, output_type=RECORD)
        .key_by(lambda r: r[0], key_type=Types.STRING())
        .process(CloseDays())
    )
    env.execute("oulad-flink-alerts")


if __name__ == "__main__":
    main()
