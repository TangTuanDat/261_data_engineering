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
    topic_vle_clicks: str = "oulad.vle.clicks"
    topic_submissions: str = "oulad.assessment.submissions"
    # One message per simulated day, sent after that day's events are flushed.
    topic_clock: str = "oulad.sim.clock"

    cassandra_host: str = field(default_factory=lambda: _env("CASSANDRA_HOST", "cassandra"))
    cassandra_keyspace: str = field(default_factory=lambda: _env("CASSANDRA_KEYSPACE", "oulad"))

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
    # Event time of simulated day d is sim_epoch + d days. Only a conversion origin:
    # OULAD dates are relative to each presentation's start.
    sim_epoch: str = "2026-01-01"
    # Streaming: late events beyond this are dropped; bounded micro-batch size.
    watermark: str = "2 days"
    max_offsets_per_trigger: int = field(
        default_factory=lambda: int(_env("MAX_OFFSETS_PER_TRIGGER", "200000"))
    )

    def layer_path(self, layer: str, table: str = "") -> str:
        base = f"{self.lakehouse_dir}/{layer}"
        return f"{base}/{table}" if table else base

    @property
    def checkpoint_dir(self) -> str:
        return f"{self.lakehouse_dir}/_checkpoints"


settings = Settings()
