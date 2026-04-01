# Architecture

## Overview

This repository models a fraud-signal streaming service with four explicit reliability controls:

- contract validation before business logic
- watermark-bounded event-time state
- DLQ and late-topic isolation instead of silent drops
- duplicate-safe sink writes

## Components

- `src/producer/mock_fraud_producer.py`: scenario-driven producer entrypoint
- `src/jobs/fraud_signals_stream.py`: Spark Structured Streaming job
- `src/de_fraud_streaming_signals/validation.py`: contract validation and normalization rules
- `src/de_fraud_streaming_signals/processing/signals.py`: pure-python signal and lateness logic used in tests
- `src/de_fraud_streaming_signals/sink/postgres.py`: Postgres upsert sink
- `docker/postgres/init/01_fraud_sink.sql`: local sink schema
- `data/sample/events/`: deterministic scenarios for baseline, duplicates, malformed, and late traffic

## Streaming shape

```mermaid
flowchart TD
    A[Scenario files] --> B[Kafka producer]
    B --> C[fraud.transactions.v1]
    C --> D[Spark parse + validate]
    D --> E[fraud.transactions.dlq.v1]
    D --> F[Timeliness classification]
    F --> G[fraud.transactions.late.v1]
    F --> H[Watermark 15m + dropDuplicates(event_id)]
    H --> I[fraud_signal_events]
    H --> J[merchant_risk_summary]
    H --> K[failed_transaction_bursts]
    H --> L[transaction_alerts]
    H --> M[checkpoint state]
```

## Data model

Primary topic event fields:

- `event_id`
- `payment_id`
- `merchant_id`
- `customer_id`
- `card_fingerprint`
- `amount`
- `currency`
- `status`
- `risk_score`
- `event_time`
- `ingestion_time`

Result datasets:

- `fraud_signal_events`: row-level suspicious-event feed
- `merchant_risk_summary`: windowed merchant aggregates
- `failed_transaction_bursts`: windowed failed-payment bursts
- `transaction_alerts`: operator-facing alert stream persisted to Postgres

## Design decisions

- Kafka topic names are versioned because schema and retention policies evolve.
- Watermarking is set to `15 minutes` to make the late-event path explicit and testable.
- Duplicate safety is handled both in-stream and at the sink because restarts and replay are normal operating conditions.
- Postgres is used as the sink because it is easy to inspect locally while still supporting real upsert semantics.
