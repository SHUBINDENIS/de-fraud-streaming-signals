CREATE TABLE IF NOT EXISTS fraud_signal_events (
    event_id TEXT PRIMARY KEY,
    payment_id TEXT NOT NULL,
    merchant_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    card_fingerprint TEXT NOT NULL,
    country_code TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    status TEXT NOT NULL,
    risk_score NUMERIC(8, 4) NOT NULL,
    payment_method TEXT NOT NULL,
    event_time TIMESTAMP NOT NULL,
    ingestion_time TIMESTAMP NOT NULL,
    timeliness_class TEXT NOT NULL,
    suspicious_reasons_json JSONB NOT NULL,
    alert_required BOOLEAN NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS merchant_risk_summary (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    merchant_id TEXT NOT NULL,
    transactions_total INTEGER NOT NULL,
    failed_transactions INTEGER NOT NULL,
    suspicious_transactions INTEGER NOT NULL,
    avg_risk_score NUMERIC(8, 4) NOT NULL,
    unique_cards INTEGER NOT NULL,
    updated_at TIMESTAMP NOT NULL,
    PRIMARY KEY (window_start, window_end, merchant_id)
);

CREATE TABLE IF NOT EXISTS failed_transaction_bursts (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    merchant_id TEXT NOT NULL,
    failed_transactions INTEGER NOT NULL,
    distinct_cards INTEGER NOT NULL,
    max_risk_score NUMERIC(8, 4) NOT NULL,
    burst_flag BOOLEAN NOT NULL,
    updated_at TIMESTAMP NOT NULL,
    PRIMARY KEY (window_start, window_end, merchant_id)
);

CREATE TABLE IF NOT EXISTS transaction_alerts (
    alert_id TEXT PRIMARY KEY,
    alert_type TEXT NOT NULL,
    event_id TEXT NULL,
    merchant_id TEXT NULL,
    card_fingerprint TEXT NULL,
    window_start TIMESTAMP NULL,
    window_end TIMESTAMP NULL,
    severity TEXT NOT NULL,
    details_json JSONB NOT NULL,
    created_at TIMESTAMP NOT NULL
);
