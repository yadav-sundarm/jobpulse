.PHONY: up up-bi down logs psql test reset
up:
	docker compose up -d --build
up-bi:  ## start everything including Metabase (needs ~1 GB more RAM)
	docker compose --profile bi up -d --build
down:
	docker compose --profile bi down
logs:
	docker compose logs -f --tail=100
psql:
	docker compose exec postgres psql -U $${POSTGRES_USER:-jobpulse} -d $${POSTGRES_DB:-jobpulse}
test:
	pytest -q
reset:  ## DANGER: wipes all volumes (warehouse, Airflow, Metabase)
	docker compose --profile bi down -v
