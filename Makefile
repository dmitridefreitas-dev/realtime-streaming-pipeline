# Convenience targets. On Windows, run the docker commands directly if you
# do not have `make` installed.

.PHONY: up down logs ps psql clean scale bench

up:            ## Build and start the full stack
	docker compose up --build

up-detached:   ## Start in the background
	docker compose up --build -d

scale:         ## Start with a 3-replica consumer group
	docker compose up --build --scale consumer=3

bench:         ## Run the end-to-end benchmark harness (needs kafka-python on host)
	python scripts/benchmark.py --events 20000 --rate 0

down:          ## Stop and remove the Postgres volume
	docker compose down -v

logs:          ## Tail logs from every service
	docker compose logs -f

ps:            ## Show container status
	docker compose ps

psql:          ## Open a psql shell in the Postgres container
	docker compose exec postgres psql -U streamscope -d streamscope

clean:         ## Remove stopped containers, networks, and volumes
	docker compose down -v --remove-orphans
