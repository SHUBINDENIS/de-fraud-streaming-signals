from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
JOB_TEXT = (ROOT / "src" / "jobs" / "fraud_signals_stream.py").read_text(encoding="utf-8")


def test_streaming_job_uses_watermark_and_deduplication() -> None:
    assert '.withWatermark("event_time", settings.watermark_delay)' in JOB_TEXT
    assert '.dropDuplicates(["event_id"])' in JOB_TEXT


def test_streaming_job_routes_invalid_and_late_events() -> None:
    assert '.option("topic", settings.dlq_topic)' in JOB_TEXT
    assert '.option("topic", settings.late_topic)' in JOB_TEXT


def test_streaming_job_publishes_all_expected_outputs() -> None:
    for table_name in (
        "fraud_signal_events",
        "merchant_risk_summary",
        "failed_transaction_bursts",
        "transaction_alerts",
    ):
        assert f'"{table_name}"' in JOB_TEXT
