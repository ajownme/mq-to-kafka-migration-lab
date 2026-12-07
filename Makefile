.PHONY: install install-all test snapshots dataset lint contract infra-up apps-up down register-cdc fault-smoke record-live

install:
	pip install -e ".[dev]"

install-all:
	pip install -e ".[dev,services]"

test:
	pytest -q

snapshots:
	migration-lab gen-snapshots

dataset:          # incident dataset release -> dist/incident-dataset-v1.zip
	python scripts/package_data.py 1

contract:
	migration-lab contract-check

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

delivery-test:    # live stack up; 20 crashes under load, ~7 min
	python scripts/delivery_test.py

record-live:      # live stack up with CDC registered; ~3.5 h for all scenarios
	python scripts/record_live.py
