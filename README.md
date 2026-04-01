# de-fraud-streaming-signals

`de-fraud-streaming-signals` is a streaming data platform project for near-real-time fraud and risk monitoring in a payments environment. It combines Kafka topics, Spark Structured Streaming, event-time processing, watermarking, checkpointing, DLQ isolation, duplicate-safe sinks, and operator-friendly recovery workflows.

Key entrypoints:

- streaming job: [`src/jobs/fraud_signals_stream.py`](src/jobs/fraud_signals_stream.py)
- producer and scenarios: [`src/de_fraud_streaming_signals/producer/`](src/de_fraud_streaming_signals/producer/)
- sink logic: [`src/de_fraud_streaming_signals/sink/postgres.py`](src/de_fraud_streaming_signals/sink/postgres.py)
- operations docs: [`docs/README.md`](docs/README.md)

## 1. Problem

A payment platform emits transaction events continuously. Fraud and risk teams need low-latency operational signals, not only a historical batch report. They need to answer questions such as:

- Are failed transactions spiking for a merchant right now?
- Is the same card fingerprint being used repeatedly across a short time window?
- Which merchants are accumulating suspicious or high-risk events?
- Which events arrived late, and which were too late to trust in the real-time window?

The system must keep running under imperfect conditions:

- producers can retry and emit duplicates
- events can arrive out of order
- some payloads are malformed or violate the contract
- the streaming job can restart and must recover without silently corrupting result tables

This repository models that operational reality with a local-first stack that still looks like a small production service.

## 2. Architecture

```mermaid
flowchart LR
    A[Scenario producer] --> B[Kafka fraud.transactions.v1]
    B --> C[Spark Structured Streaming]
    C --> D[Schema validation]
    D --> E[Watermark + dedup]
    D --> F[DLQ topic]
    E --> G[fraud_signal_events]
    E --> H[merchant_risk_summary]
    E --> I[failed_transaction_bursts]
    E --> J[transaction_alerts]
    E --> K[late-events topic]
    E --> L[checkpoint state]
    G --> M[Fraud ops]
    H --> M
    I --> M
    J --> M
```

Topic layout:

- `fraud.transactions.v1`: primary transaction event topic
- `fraud.transactions.dlq.v1`: malformed or contract-breaking events
- `fraud.transactions.late.v1`: valid but too-late events routed out of the real-time window

Partitioning and delivery are intentionally explicit. Kafka provides the replayable transport, Spark handles event-time state, and Postgres stores curated result tables with `ON CONFLICT` upserts for duplicate-safe recovery.

## 3. Stack

- Python: producer tooling, validation helpers, sink upsert logic, and local CLI
- Kafka: partitioned event transport and replay source
- Spark Structured Streaming: event-time processing, watermarking, micro-batching, and checkpoint recovery
- Postgres: analytical sink for fraud signal tables and operator inspection
- Docker Compose: reproducible local stack
- pytest: unit and scenario tests for parsing, late-event logic, and fraud rules
- GitHub Actions: lint, tests, and repository validation

## 4. Data Flow

### Event generation

The repository includes deterministic scenario files for:

- baseline traffic
- duplicate events
- malformed events
- late-event traffic

The producer sends those raw lines into Kafka so operator workflows can be demonstrated locally.

### Ingestion

Spark subscribes to `fraud.transactions.v1` and reads Kafka metadata such as topic, partition, offset, and broker timestamp alongside the JSON payload.

### Validation

Payloads must satisfy the event contract:

- required fields must be present
- amount must be positive
- risk score must be between `0` and `1`
- status must be in the accepted set

Failures are isolated to `fraud.transactions.dlq.v1` instead of stopping the stream.

### Event-time processing

Valid events use `event_time` as the event-time column. The stream applies:

- watermark: `15 minutes`
- deduplication key: `event_id`
- micro-batch checkpoints under `checkpoints/fraud-signals`

This allows out-of-order data inside the tolerated window while bounding state size.

### Late event handling

The repository distinguishes between:

- `late_within_watermark`: delayed but still processed in the real-time window
- `too_late`: delayed beyond the configured watermark and routed to `fraud.transactions.late.v1`

That makes the degradation path visible instead of silently dropping those events.

### Result publishing

Valid deduplicated events are transformed into these datasets:

- `fraud_signal_events`
- `merchant_risk_summary`
- `failed_transaction_bursts`
- `transaction_alerts`

Each sink write uses an upsert key so replayed micro-batches or restart recovery do not multiply rows.

## 5. How to Run

### Start services

```bash
make bootstrap
make up
```

Services:

- Kafka: `localhost:9092`
- Spark master UI: `http://localhost:8081`
- Postgres: `localhost:5433`

### Install local Python dependencies

```bash
python -m pip install -e ".[dev]"
```

### Submit the streaming job

```bash
make spark-submit
```

### Produce baseline traffic

```bash
make produce SCENARIO=baseline
```

### Simulate malformed events

```bash
make produce SCENARIO=malformed
```

### Simulate late events

```bash
make produce SCENARIO=late_events
```

### Run tests

```bash
make test
```

### Inspect result tables

```bash
make inspect-table TABLE=fraud_signal_events LIMIT=20
make inspect-table TABLE=transaction_alerts LIMIT=20
```

### Navigate the repo

- docs index: [`docs/README.md`](docs/README.md)
- architecture: [`docs/architecture.md`](docs/architecture.md)
- runbook: [`docs/runbook.md`](docs/runbook.md)
- streaming job: [`src/jobs/fraud_signals_stream.py`](src/jobs/fraud_signals_stream.py)
- producer CLI: [`src/de_fraud_streaming_signals/cli.py`](src/de_fraud_streaming_signals/cli.py)
- tests: [`tests/`](tests/)

## 6. Delivery / Processing Semantics

### Checkpointing

Every streaming query has its own checkpoint directory under `checkpoints/fraud-signals`. Offsets and state are recovered from those directories on restart, which makes processing restart-safe under ordinary failures.

### Watermarking

The stream uses a `15 minute` watermark on `event_time`. This is a pragmatic local default:

- long enough to accept realistic short delays
- short enough to keep state bounded
- explicit enough to explain what happens to older events

### Duplicate-safe logic

The design assumes at-least-once delivery from Kafka into Spark. Duplicate safety comes from two controls:

1. `dropDuplicates(["event_id"])` after watermarking in the stream
2. `ON CONFLICT DO UPDATE` when writing result tables to Postgres

That does not promise transport-level exactly-once semantics. It does provide business-level duplicate safety for the chosen keys.

### Recovery assumptions

- transient restarts recover from checkpoints
- replayed Kafka data is safe because the sink is idempotent at the table key level
- malformed events remain isolated in DLQ and do not block valid processing
- too-late events are preserved in a separate topic for offline review or reconciliation

## 7. Failure Handling

Expected operational scenarios:

- Kafka unavailable: producers fail fast, the Spark job cannot consume, and no offsets progress
- malformed event spike: DLQ volume increases while valid traffic continues
- restart after failure: Spark resumes from checkpoints and sink upserts protect against duplicate rows
- checkpoint issue: operators may need to stop the job, inspect or reset checkpoint state, and replay from Kafka
- Postgres sink failure: micro-batches fail visibly and are retried instead of silently dropped

The recovery commands and inspection workflows are documented in [docs/runbook.md](docs/runbook.md).

## 8. Result Tables

### `fraud_signal_events`

Row-level fraud-enriched event stream. Answers:

- Which events were suspicious?
- Which were late but still accepted?
- Which event-level reasons triggered review?

### `merchant_risk_summary`

Windowed merchant aggregates. Answers:

- Which merchants are accumulating failures or suspicious traffic?
- Which merchants have elevated average risk scores over the last window?

### `failed_transaction_bursts`

Windowed failed-event bursts per merchant. Answers:

- Where are failed payments clustering unusually fast?
- Which merchants should be triaged first?

### `transaction_alerts`

Operator-facing alert feed. Answers:

- Which individual or aggregated conditions should trigger immediate investigation?
- Which events indicate repeated card usage or abnormal merchant patterns?
