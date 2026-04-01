from datetime import datetime, timezone

from de_fraud_streaming_signals.models import FraudEvent
from de_fraud_streaming_signals.processing.signals import (
    TimelinessClass,
    build_event_signal,
    classify_timeliness,
)


def _event(**overrides: object) -> FraudEvent:
    defaults = {
        "event_id": "evt_1",
        "payment_id": "pmt_1",
        "merchant_id": "mrc_1",
        "customer_id": "cust_1",
        "card_fingerprint": "card_fp_1",
        "country_code": "NL",
        "currency": "EUR",
        "amount": 120.0,
        "status": "captured",
        "risk_score": 0.40,
        "payment_method": "card",
        "event_time": datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
        "ingestion_time": datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
    }
    defaults.update(overrides)
    return FraudEvent(**defaults)


def test_classify_timeliness_on_time() -> None:
    assert classify_timeliness(_event(), 15) == TimelinessClass.ON_TIME


def test_classify_timeliness_within_watermark() -> None:
    event = _event(ingestion_time=datetime(2026, 1, 1, 10, 10, tzinfo=timezone.utc))
    assert classify_timeliness(event, 15) == TimelinessClass.LATE_WITHIN_WATERMARK


def test_classify_timeliness_too_late() -> None:
    event = _event(ingestion_time=datetime(2026, 1, 1, 10, 30, tzinfo=timezone.utc))
    assert classify_timeliness(event, 15) == TimelinessClass.TOO_LATE


def test_build_event_signal_marks_high_risk_and_large_amount() -> None:
    event = _event(amount=800.0, risk_score=0.97)
    signal = build_event_signal(event, 15, 0.90, 500.0)
    assert signal.alert_required is True
    assert "high_risk_score" in signal.suspicious_reasons
    assert "large_amount" in signal.suspicious_reasons


def test_build_event_signal_marks_late_but_not_too_late() -> None:
    event = _event(
        status="failed",
        ingestion_time=datetime(2026, 1, 1, 10, 12, tzinfo=timezone.utc),
    )
    signal = build_event_signal(event, 15, 0.90, 500.0)
    assert signal.timeliness_class == TimelinessClass.LATE_WITHIN_WATERMARK
    assert "failed_or_chargeback" in signal.suspicious_reasons
    assert "late_event" in signal.suspicious_reasons
