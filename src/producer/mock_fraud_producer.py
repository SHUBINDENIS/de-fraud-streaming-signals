import json
import time

from kafka import KafkaProducer


def build_event(index: int) -> dict:
    return {
        "event_id": f"evt_{index}",
        "payment_id": f"pmt_{index}",
        "customer_id": f"cust_{index}",
        "risk_score": 0.91,
        "event_time": "2026-01-01T10:00:00Z",
        "signal_type": "velocity_spike",
    }


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    for index in range(10):
        producer.send("fraud.events", build_event(index))
        time.sleep(1)
    producer.flush()


if __name__ == "__main__":
    main()
