.PHONY: up up-bi down logs psql test migrate run-day backfill reset
SHELL := /bin/bash
DATE ?= $(shell date -u +%F)

up:            ## start Postgres + Airflow (low-memory default)
	mkdir -p airflow_logs data/raw
	docker compose up -d --build
up-bi:         ## also start Metabase (needs ~1 GB more RAM)
	mkdir -p airflow_logs data/raw
	docker compose --profile bi up -d --build
down:
	docker compose --profile bi down
logs:
	docker compose logs -f --tail=100
psql:
	docker compose exec postgres psql -U $${POSTGRES_USER:-jobpulse} -d $${POSTGRES_DB:-jobpulse}
test:          ## run unit + integration tests inside the Airflow container
	docker compose exec -T airflow-scheduler python -m pytest /opt/airflow/tests -q -p no:cacheprovider
migrate:       ## apply sql/*.sql to an EXISTING database (all files are idempotent)
	docker compose exec -T postgres sh -c 'for f in /sql/*.sql; do echo "applying $$f"; psql -v ON_ERROR_STOP=1 -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -f "$$f"; done'
run-day:       ## run the whole pipeline for one date without Airflow: make run-day DATE=2026-11-29
	docker compose exec airflow-scheduler python -m jobpulse.pipeline --date $(DATE)
backfill:      ## make backfill START=2026-11-01 END=2026-11-07
	python3 scripts/backfill.py --start $(START) --end $(END)
reset:         ## DANGER: wipes all volumes (warehouse, Airflow, Metabase)
	docker compose --profile bi down -v
