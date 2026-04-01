# de-fraud-streaming-signals

Production-style streaming scaffold for fraud signals. The repository is designed to demonstrate Kafka-based ingestion, Spark Structured Streaming, late-event handling, checkpointing, DLQ routing, and an idempotent sink.

## 1. Problem

Fraud teams need near-real-time signals on suspicious payment activity, but event streams are messy: duplicates happen, clocks drift, producers retry, and malformed payloads must not break the whole pipeline.

## 2. Architecture

```mermaid
flowchart LR
    A[Fraud event producer] --> B[Kafka topic fraud.events]
    B --> C[Spark Structured Streaming]
    C --> D[fraud_signals table]
    C --> E[fraud.events.dlq]
    C --> F[Checkpoint storage]
    D --> G[Fraud analyst dashboard]
    E --> H[Incident triage]
```

The core design goal is controlled degradation. Valid events continue through the pipeline, late-but-acceptable events are still processed, and malformed or unrecoverable records are diverted to a DLQ for follow-up.

## 3. Stack

- Kafka: ordered event transport and topic-level isolation
- Spark Structured Streaming: stateful stream processing with watermarks
- Postgres: idempotent sink via upsert semantics
- Docker Compose: local Kafka, Spark, and sink services
- GitHub Actions: lint, tests, and scaffold validation

## 4. Data flow

1. A mock producer emits payment-risk events into `fraud.events`.
2. Spark parses the payload, validates the schema, and assigns event time.
3. Watermarking keeps bounded state while accepting late events inside the tolerance window.
4. Deduplication is performed on `event_id`.
5. Clean records are upserted into the sink; malformed ones go to `fraud.events.dlq`.

## 5. How to run

```bash
make up
```

After startup, Kafka is exposed on `localhost:9092`, Spark master on `localhost:7077`, and Postgres on `localhost:5433`.

## 6. Results

The scaffold is prepared for these outcomes:

- `fraud.events`: main ingestion topic
- `fraud.events.dlq`: poison-pill and schema-failure topic
- `fraud_signals`: sink table keyed by `event_id`
- `checkpoint/fraud_signals`: checkpoint directory for restart continuity

## 7. Operations

- Backpressure: Spark micro-batch settings should cap intake during sink or broker slowdown
- Monitoring: consumer lag, micro-batch duration, processed rows, DLQ volume
- SLA: suspicious-event signal available within `2 minutes` of arrival under nominal load
- Common failures: malformed JSON, broker outage, duplicate replay, sink connectivity loss

### Delivery guarantees

The intended delivery model is at-least-once from Kafka to Spark, with idempotent sink writes converting replay into safe upserts. Exactly-once behavior is approached at the business-key level, not assumed from the transport alone.

### Checkpointing

Spark checkpoints persist offsets and state so a restarted job resumes from the last committed progress point instead of replaying the whole topic.

### Watermarking

Events arriving within the watermark threshold are still eligible for aggregation and deduplication. Older events can be routed to DLQ or a reconciliation flow depending on the final design.

### Duplicates handling

Duplicates are expected. The design uses `event_id` for deduplication in-stream and `ON CONFLICT DO UPDATE` semantics in the sink.

### Error scenarios

Schema failures, poison messages, and sink write errors should not stop ingestion for valid records. The runbook defines when to retry, when to park data in DLQ, and when to reprocess from checkpoints.
