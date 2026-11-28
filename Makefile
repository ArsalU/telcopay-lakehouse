# =============================================================================
# TelcoPay Lakehouse - Developer & Operations Makefile
# =============================================================================
.PHONY: demo quickstart stress chaos heal status dagster-run ui up down migrate seed dbt test verify-clean hot-ods stream verify-cloud

PYTHON ?= python
DAYS ?= 7
ROWS ?= 5000
MODE ?= MISSING_IN_BILLER
DATE ?= 2026-06-01

demo:
	$(PYTHON) run.py

quickstart:
	$(PYTHON) run.py --quickstart

stress:
	$(PYTHON) run.py --stress --days $(DAYS) --rows-per-day $(ROWS)

chaos:
	$(PYTHON) run.py --chaos $(MODE)

heal:
	$(PYTHON) run.py --heal

status:
	$(PYTHON) run.py --status

dagster-run:
	$(PYTHON) run.py --dagster-run $(DATE)

ui:
	$(PYTHON) run.py --ui

up:
	docker compose up -d

down:
	docker compose down

migrate:
	$(PYTHON) -c "from scripts.seed_source_db import init_schema; init_schema()"

seed:
	$(PYTHON) scripts/seed_multi_source.py --days 3 --rows-per-day 500 --anomaly-mode NONE

dbt:
	$(PYTHON) -m dbt.cli.main seed --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
	$(PYTHON) -m dbt.cli.main run --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1
	$(PYTHON) -m dbt.cli.main test --project-dir dbt_telcopay --profiles-dir dbt_telcopay --threads 1

test:
	$(PYTHON) -m pytest tests/ -v

verify-clean:
	$(PYTHON) scripts/verify_anonymization.py
	$(PYTHON) scripts/verify_audit_chain.py

hot-ods:
	$(PYTHON) run.py --hot-ods

stream:
	$(PYTHON) scripts/stream_ods_worker.py --duration 10 --interval 2 --batch-size 10 --settlement-date 2026-06-04

verify-cloud:
	$(PYTHON) scripts/verify_e2_medium_readiness.py --mode all
