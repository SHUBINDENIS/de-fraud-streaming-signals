PYTHON ?= python3
SCENARIO ?= baseline
TABLE ?= fraud_signal_events
LIMIT ?= 20
TOPIC ?= fraud.transactions.v1
MESSAGES ?= 20
SPARK_PACKAGES ?= org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.5

.PHONY: bootstrap install up down logs lint test validate ci spark-submit produce list-scenarios inspect-table inspect-topic inspect-dlq inspect-late-topic help

bootstrap:
	@test -f .env || cp .env.example .env
	@mkdir -p checkpoints/fraud-signals
	@echo "Local environment prepared."

install:
	$(PYTHON) -m pip install -e ".[dev]"

up: bootstrap
	docker compose up -d --build

down:
	docker compose down --remove-orphans

logs:
	docker compose logs -f --tail=200

lint:
	$(PYTHON) -m compileall src tests scripts
	@$(PYTHON) -m ruff check src tests scripts >/dev/null 2>&1 && $(PYTHON) -m ruff check src tests scripts || true

test:
	$(PYTHON) -m pytest -q

validate:
	$(PYTHON) scripts/validate_repo.py

spark-submit:
	docker compose exec spark-master /opt/bitnami/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--packages $(SPARK_PACKAGES) \
		/opt/project/src/jobs/fraud_signals_stream.py

produce:
	$(PYTHON) -m de_fraud_streaming_signals.cli produce --scenario $(SCENARIO)

list-scenarios:
	$(PYTHON) -m de_fraud_streaming_signals.cli scenarios

inspect-table:
	$(PYTHON) -m de_fraud_streaming_signals.cli inspect --table $(TABLE) --limit $(LIMIT)

inspect-topic:
	docker compose exec kafka bash -lc "/opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic $(TOPIC) --from-beginning --max-messages $(MESSAGES)"

inspect-dlq:
	$(MAKE) inspect-topic TOPIC=fraud.transactions.dlq.v1 MESSAGES=$(MESSAGES)

inspect-late-topic:
	$(MAKE) inspect-topic TOPIC=fraud.transactions.late.v1 MESSAGES=$(MESSAGES)

ci: lint test validate

help:
	@printf "%s\n" \
	"bootstrap     - create .env and local checkpoint directories" \
	"install       - install local package and dev dependencies" \
	"up            - start Kafka, Spark, and Postgres services" \
	"down          - stop local services" \
	"logs          - tail docker compose logs" \
	"lint          - syntax-check sources and run ruff when available" \
	"test          - run pytest suite" \
	"validate      - verify repository structure and README sections" \
	"spark-submit  - submit the Structured Streaming job to local Spark" \
	"produce       - publish a scenario to Kafka (SCENARIO=name)" \
	"list-scenarios - print available producer scenarios" \
	"inspect-table - print rows from Postgres result tables" \
	"inspect-topic - read messages from a Kafka topic" \
	"inspect-dlq   - inspect the DLQ topic" \
	"inspect-late-topic - inspect the late-events topic" \
	"ci            - run local CI suite"
