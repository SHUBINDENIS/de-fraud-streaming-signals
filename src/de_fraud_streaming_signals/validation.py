from datetime import datetime, timezone
import json

from de_fraud_streaming_signals.models import FraudEvent


ALLOWED_STATUSES = {"captured", "failed", "chargeback"}
REQUIRED_FIELDS = {
    "event_id",
    "payment_id",
    "merchant_id",
    "customer_id",
    "card_fingerprint",
    "country_code",
    "currency",
    "amount",
    "status",
    "risk_score",
    "payment_method",
    "event_time",
    "ingestion_time",
}


class EventValidationError(ValueError):
    """Raised when a fraud event does not satisfy the contract."""


def _parse_timestamp(raw_value: object, field_name: str) -> datetime:
    if not isinstance(raw_value, str):
        raise EventValidationError(f"{field_name} must be an ISO-8601 string")
    return datetime.fromisoformat(raw_value.replace("Z", "+00:00")).astimezone(timezone.utc)


def validate_event_dict(payload: dict[str, object]) -> FraudEvent:
    missing = sorted(REQUIRED_FIELDS - payload.keys())
    if missing:
        raise EventValidationError(f"Missing required fields: {missing}")

    status = str(payload["status"]).strip().lower()
    if status not in ALLOWED_STATUSES:
        raise EventValidationError(f"Unsupported status: {status}")

    amount = float(payload["amount"])
    if amount <= 0:
        raise EventValidationError("amount must be positive")

    risk_score = float(payload["risk_score"])
    if not 0.0 <= risk_score <= 1.0:
        raise EventValidationError("risk_score must be between 0 and 1")

    event_time = _parse_timestamp(payload["event_time"], "event_time")
    ingestion_time = _parse_timestamp(payload["ingestion_time"], "ingestion_time")
    if ingestion_time < event_time:
        raise EventValidationError("ingestion_time cannot be earlier than event_time")

    return FraudEvent(
        event_id=str(payload["event_id"]),
        payment_id=str(payload["payment_id"]),
        merchant_id=str(payload["merchant_id"]),
        customer_id=str(payload["customer_id"]),
        card_fingerprint=str(payload["card_fingerprint"]),
        country_code=str(payload["country_code"]).upper(),
        currency=str(payload["currency"]).upper(),
        amount=round(amount, 2),
        status=status,
        risk_score=risk_score,
        payment_method=str(payload["payment_method"]).lower(),
        event_time=event_time,
        ingestion_time=ingestion_time,
    )


def parse_and_validate_raw_event(raw_payload: str) -> FraudEvent:
    try:
        payload = json.loads(raw_payload)
    except json.JSONDecodeError as exc:
        raise EventValidationError("Invalid JSON payload") from exc

    if not isinstance(payload, dict):
        raise EventValidationError("Event payload must be a JSON object")
    return validate_event_dict(payload)
