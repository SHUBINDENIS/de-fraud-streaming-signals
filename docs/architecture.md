# Architecture

## Overview

This repository models a streaming signal pipeline with three reliability controls:

- checkpointed progress
- bounded lateness via watermarking
- DLQ-based isolation for bad data

## Components

- `src/producer/mock_fraud_producer.py`: local event source for development
- `src/jobs/fraud_signals_stream.py`: Spark Structured Streaming job
- `src/schemas/fraud_event.json`: contract for incoming records

## Design decisions

- Kafka handles event buffering and replay.
- Spark state is bounded with watermarks to avoid unbounded memory growth.
- The sink is designed to be idempotent so replays are operationally safe.
