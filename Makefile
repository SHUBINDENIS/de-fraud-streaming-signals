PYTHON ?= python3

.PHONY: bootstrap up down lint test validate ci help

bootstrap:
	@test -f .env || cp .env.example .env
	@echo "Local environment prepared."

up: bootstrap
	docker compose up -d --build

down:
	docker compose down --remove-orphans

lint:
	$(PYTHON) -m compileall src tests scripts

test:
	$(PYTHON) -m unittest discover -s tests -p 'test_*.py'

validate:
	$(PYTHON) scripts/validate_repo.py

ci: lint test validate

help:
	@printf "%s\n" \
	"bootstrap  - create .env from .env.example if missing" \
	"up         - start local services with docker compose" \
	"down       - stop local services" \
	"lint       - syntax-check Python sources" \
	"test       - run repository tests" \
	"validate   - verify scaffold completeness" \
	"ci         - run local CI suite"
