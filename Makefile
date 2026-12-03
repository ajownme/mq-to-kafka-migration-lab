.PHONY: install install-all test snapshots eval eval-naive eval-llm lint infra-up apps-up down register-cdc fault-smoke

install:
	pip install -e ".[dev]"

install-all:
	pip install -e ".[dev,agent,services]"

test:
	pytest -q

snapshots:
	triage-lab gen-snapshots

eval: snapshots
	triage-lab eval --agent rules

eval-naive: snapshots
	triage-lab eval --agent naive

eval-llm: snapshots
	triage-lab eval --agent llm

lint:
	ruff check src tests scripts

infra-up:
	docker compose up -d legacy-db modern-db activemq kafka connect

apps-up:
	docker compose --profile apps up -d --build

down:
	docker compose --profile apps down -v

register-cdc:
	curl -s -X POST -H "Content-Type: application/json" --data @infra/debezium/legacy-connector.json http://localhost:8083/connectors

fault-smoke:     # live stack must be up with CDC registered; ~45 min
	bash scripts/fault_smoke.sh results/fault-smoke.phases
	python scripts/phase_report.py results/fault-smoke.phases
