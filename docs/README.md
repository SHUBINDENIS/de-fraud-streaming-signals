# Docs Index

Primary repository documentation:

- [Architecture](architecture.md)
  Streaming topology, topic flow, watermarking, deduplication, and sink design
- [Runbook](runbook.md)
  Stack startup, producer scenarios, topic inspection, restart recovery, and checkpoint handling

Main code entrypoints:

- [Streaming job](../src/jobs/fraud_signals_stream.py)
- [CLI](../src/de_fraud_streaming_signals/cli.py)
- [Scenario producer](../src/de_fraud_streaming_signals/producer/)
- [Sink upserts](../src/de_fraud_streaming_signals/sink/postgres.py)
- [Validation rules](../src/de_fraud_streaming_signals/validation.py)
