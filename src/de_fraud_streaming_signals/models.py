from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class FraudEvent:
    event_id: str
    payment_id: str
    merchant_id: str
    customer_id: str
    card_fingerprint: str
    country_code: str
    currency: str
    amount: float
    status: str
    risk_score: float
    payment_method: str
    event_time: datetime
    ingestion_time: datetime
