from dataclasses import dataclass
from enum import StrEnum

from de_fraud_streaming_signals.models import FraudEvent


class TimelinessClass(StrEnum):
    ON_TIME = "on_time"
    LATE_WITHIN_WATERMARK = "late_within_watermark"
    TOO_LATE = "too_late"


@dataclass(frozen=True)
class EventSignal:
    timeliness_class: TimelinessClass
    suspicious_reasons: list[str]
    alert_required: bool


def classify_timeliness(event: FraudEvent, watermark_delay_minutes: int) -> TimelinessClass:
    delay_minutes = (event.ingestion_time - event.event_time).total_seconds() / 60
    if delay_minutes > watermark_delay_minutes:
        return TimelinessClass.TOO_LATE
    if delay_minutes > 0:
        return TimelinessClass.LATE_WITHIN_WATERMARK
    return TimelinessClass.ON_TIME


def build_event_signal(
    event: FraudEvent,
    watermark_delay_minutes: int,
    high_risk_threshold: float,
    large_amount_threshold: float,
) -> EventSignal:
    timeliness = classify_timeliness(event, watermark_delay_minutes)
    reasons: list[str] = []

    if event.risk_score >= high_risk_threshold:
        reasons.append("high_risk_score")
    if event.amount >= large_amount_threshold:
        reasons.append("large_amount")
    if event.status in {"failed", "chargeback"}:
        reasons.append("failed_or_chargeback")
    if timeliness == TimelinessClass.LATE_WITHIN_WATERMARK:
        reasons.append("late_event")

    return EventSignal(
        timeliness_class=timeliness,
        suspicious_reasons=reasons,
        alert_required=bool(reasons),
    )
