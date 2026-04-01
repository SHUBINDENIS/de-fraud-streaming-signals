# Runbook

## Standard start

```bash
make up
```

## Common incidents

### DLQ spike

- Inspect malformed payloads first.
- Separate schema regression from producer-side data corruption.
- Reprocess only after the parser and contract are aligned.

### Checkpoint corruption

- Stop the job before deleting or replacing checkpoint state.
- Prefer replay from Kafka with an idempotent sink over manual sink patching.

### Late-event surge

- Check whether watermark settings are too strict for the source behavior.
- Measure the business impact before widening lateness tolerances.

## Recovery guidance

- Restart from checkpoints for transient failures.
- Replay from Kafka for logic fixes when the sink remains idempotent.
- Use the DLQ as a bounded triage queue, not as permanent storage.
