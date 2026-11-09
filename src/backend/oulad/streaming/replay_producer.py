"""Replay studentVle and studentAssessment into Kafka, one simulated day at a time.

Events are JSON, keyed by id_student, sent to settings.topic_vle_clicks and
settings.topic_submissions. After each simulated day the producer flushes and
sleeps settings.replay_seconds_per_day.

Run: python3 -m oulad.streaming.replay_producer
"""


def main() -> None:
    raise NotImplementedError("Kafka replay producer not implemented yet")


if __name__ == "__main__":
    main()
