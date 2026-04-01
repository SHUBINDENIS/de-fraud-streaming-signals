import time

from de_fraud_streaming_signals.producer.scenarios import load_scenario_lines
from de_fraud_streaming_signals.settings import StreamingSettings


def publish_scenario(
    settings: StreamingSettings,
    scenario_name: str,
    delay_ms: int = 100,
) -> int:
    try:
        from kafka import KafkaProducer  # type: ignore[import-not-found]
    except ModuleNotFoundError as exc:  # pragma: no cover - runtime dependency
        raise RuntimeError("kafka-python is required to publish scenarios") from exc

    producer = KafkaProducer(
        bootstrap_servers=settings.bootstrap_servers,
        value_serializer=lambda raw_line: raw_line.encode("utf-8"),
    )
    lines = load_scenario_lines(settings, scenario_name)
    for line in lines:
        producer.send(settings.source_topic, line)
        if delay_ms:
            time.sleep(delay_ms / 1000)
    producer.flush()
    producer.close()
    return len(lines)
