import pytest

from de_fraud_streaming_signals.validation import EventValidationError, parse_and_validate_raw_event


def test_parse_and_validate_raw_event_normalizes_fields() -> None:
    raw_payload = (
        '{"event_id":"evt_1","payment_id":"pmt_1","merchant_id":"mrc_1","customer_id":"cust_1",'
        '"card_fingerprint":"card_fp_1","country_code":"nl","currency":"eur","amount":120.0,'
        '"status":"captured","risk_score":0.5,"payment_method":"card",'
        '"event_time":"2026-01-01T10:00:00Z","ingestion_time":"2026-01-01T10:00:10Z"}'
    )

    event = parse_and_validate_raw_event(raw_payload)

    assert event.country_code == "NL"
    assert event.currency == "EUR"
    assert event.payment_method == "card"


def test_parse_and_validate_raw_event_rejects_invalid_json() -> None:
    with pytest.raises(EventValidationError):
        parse_and_validate_raw_event("not-json")


def test_parse_and_validate_raw_event_rejects_negative_amount() -> None:
    raw_payload = (
        '{"event_id":"evt_2","payment_id":"pmt_2","merchant_id":"mrc_2","customer_id":"cust_2",'
        '"card_fingerprint":"card_fp_2","country_code":"nl","currency":"eur","amount":-5.0,'
        '"status":"captured","risk_score":0.5,"payment_method":"card",'
        '"event_time":"2026-01-01T10:00:00Z","ingestion_time":"2026-01-01T10:00:10Z"}'
    )

    with pytest.raises(EventValidationError):
        parse_and_validate_raw_event(raw_payload)
