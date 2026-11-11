"""Runtime settings, read from environment variables set in docker-compose.yml."""

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    raw_dir: str = field(default_factory=lambda: _env("OULAD_RAW_DIR", "/data/raw"))
    lakehouse_dir: str = field(default_factory=lambda: _env("OULAD_LAKEHOUSE_DIR", "/data/lakehouse"))

    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "kafka:9092"))
    # Benchmark runs set another prefix to replay into fresh topics (oulad.bench.stream).
    topic_prefix: str = field(default_factory=lambda: _env("KAFKA_TOPIC_PREFIX", "oulad"))

    @property
    def topic_vle_clicks(self) -> str:
        return f"{self.topic_prefix}.vle.clicks"

    @property
    def topic_submissions(self) -> str:
        return f"{self.topic_prefix}.assessment.submissions"

    @property
    def topic_clock(self) -> str:
        """One message per simulated day, sent after that day's events are flushed."""
        return f"{self.topic_prefix}.sim.clock"

    cassandra_host: str = field(default_factory=lambda: _env("CASSANDRA_HOST", "cassandra"))
    cassandra_keyspace: str = field(default_factory=lambda: _env("CASSANDRA_KEYSPACE", "oulad"))

    # Empty: local mode (spark.master in spark-defaults.conf). spark://spark-master:7077
    # runs the executors in the spark-worker containers (compose profile "cluster").
    spark_master: str = field(default_factory=lambda: _env("SPARK_MASTER_URL", ""))
    spark_executor_memory: str = field(default_factory=lambda: _env("SPARK_EXECUTOR_MEMORY", "2g"))
    # Stall watchdog (oulad.spark), for development runs only: off unless
    # SPARK_STALL_WATCHDOG=1. It cancels all jobs when a stage has tasks left but none
    # running for stall_idle_seconds, or when no task finishes for stall_seconds.
    stall_watchdog: bool = field(default_factory=lambda: _env("SPARK_STALL_WATCHDOG", "0") == "1")
    stall_idle_seconds: int = field(default_factory=lambda: int(_env("SPARK_STALL_IDLE_SECONDS", "60")))
    stall_seconds: int = field(default_factory=lambda: int(_env("SPARK_STALL_SECONDS", "600")))

    thrift_host: str = field(default_factory=lambda: _env("SPARK_THRIFT_HOST", "spark-thrift"))
    thrift_port: int = field(default_factory=lambda: int(_env("SPARK_THRIFT_PORT", "10000")))

    # BR1 alert rule: inactive for >= N days, or 7-day clicks < alpha * module median.
    # The report leaves N and alpha as configuration; these defaults are placeholders.
    alert_inactive_days: int = field(default_factory=lambda: int(_env("ALERT_INACTIVE_DAYS", "14")))
    alert_low_activity_ratio: float = field(
        default_factory=lambda: float(_env("ALERT_LOW_ACTIVITY_RATIO", "0.25"))
    )

    # Seconds of wall-clock time per simulated day during Kafka replay.
    replay_seconds_per_day: float = field(
        default_factory=lambda: float(_env("REPLAY_SECONDS_PER_DAY", "5"))
    )
    # Last simulated day of the default replay. Days -25..60 cover BR1 (alerts from day 0)
    # and BR2 (40 deadlines in 19 of 22 presentations) for the demo; the data goes
    # to day 269.
    replay_to_day: int = field(default_factory=lambda: int(_env("REPLAY_TO_DAY", "60")))
    # Event time of simulated day d is sim_epoch + d days. Only a conversion origin:
    # OULAD dates are relative to each presentation's start.
    sim_epoch: str = "2026-01-01"
    # Streaming: events more than this behind the latest event time are dropped as late.
    # Micro-batches are not size-capped: a cap makes Spark read each topic in proportion
    # to its backlog, the topics drift apart in event time, and the watermark then drops
    # on-time events of the slower topic.
    watermark: str = "2 days"

    def layer_path(self, layer: str, table: str = "") -> str:
        base = f"{self.lakehouse_dir}/{layer}"
        return f"{base}/{table}" if table else base

    @property
    def checkpoint_dir(self) -> str:
        return f"{self.lakehouse_dir}/_checkpoints"


settings = Settings()
