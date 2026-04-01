from dataclasses import dataclass


@dataclass(frozen=True)
class StreamingSettings:
    source_topic: str = "fraud.events"
    dlq_topic: str = "fraud.events.dlq"
    checkpoint_path: str = "./checkpoint/fraud_signals"
    watermark_delay: str = "10 minutes"
    sink_table: str = "fraud_signals"
    dedup_key: str = "event_id"
