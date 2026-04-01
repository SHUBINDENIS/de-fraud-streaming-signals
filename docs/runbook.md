# Runbook

## Start the stack

```bash
make bootstrap
make up
python -m pip install -e ".[dev]"
```

## Submit the streaming job

```bash
make spark-submit
```

## Inspect Kafka topics

List topics:

```bash
docker compose exec kafka bash -lc "/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list"
```

Inspect main topic:

```bash
make inspect-topic TOPIC=fraud.transactions.v1 MESSAGES=10
```

Inspect DLQ:

```bash
make inspect-topic TOPIC=fraud.transactions.dlq.v1 MESSAGES=10
```

Inspect late-topic:

```bash
make inspect-topic TOPIC=fraud.transactions.late.v1 MESSAGES=10
```

## Simulate scenarios

Baseline:

```bash
make produce SCENARIO=baseline
```

Malformed events:

```bash
make produce SCENARIO=malformed
```

Late events:

```bash
make produce SCENARIO=late_events
```

Duplicate replay:

```bash
make produce SCENARIO=duplicates
```

## Inspect result tables

```bash
make inspect-table TABLE=fraud_signal_events LIMIT=20
make inspect-table TABLE=merchant_risk_summary LIMIT=20
make inspect-table TABLE=failed_transaction_bursts LIMIT=20
make inspect-table TABLE=transaction_alerts LIMIT=20
```

## Test late events

1. Start the stream with `make spark-submit`
2. Produce the `late_events` scenario
3. Inspect `fraud.transactions.late.v1`
4. Confirm that in-window delayed events still appear in `fraud_signal_events`

## Recover after failure

### Spark job restart

- restart the job with `make spark-submit`
- confirm checkpoint reuse under `checkpoints/fraud-signals`
- verify that sink tables did not duplicate rows unexpectedly

### Kafka unavailable

- confirm broker health with `docker compose ps`
- inspect logs with `docker compose logs kafka`
- do not delete checkpoints; fix broker availability first

### Malformed event spike

- inspect the DLQ topic
- separate parser failures from upstream contract changes
- keep valid flow running while triaging the bad slice

### Checkpoint issue

- stop the Spark job before modifying checkpoint directories
- only reset checkpoints when replay from Kafka is intentional
- confirm sink upsert keys before replaying historical traffic
