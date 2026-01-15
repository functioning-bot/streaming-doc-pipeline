.PHONY: up down logs produce benchmark test integ-test stop-db start-db demo-dlq demo-duplicate

COMPOSE=docker compose
MESSAGES?=1000
BODY_SIZE?=1024
PARTITIONS?=3
PROFILE?=small

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f --tail=200

produce:
	python producer/main.py --messages $(MESSAGES) --body-size $(BODY_SIZE)

benchmark:
	python tools/benchmark.py --messages $(MESSAGES) --partitions $(PARTITIONS) --payload-profile $(PROFILE)

test:
	PYTHONPATH=. python -m pytest tests

integ-test:
	PYTHONPATH=. python -m pytest tests/integration -s

stop-db:
	$(COMPOSE) stop postgres

start-db:
	$(COMPOSE) start postgres

demo-dlq:
	python tools/send_malformed.py

demo-duplicate:
	python tools/generate_events.py --count 5 --output results/duplicate_events.jsonl
	python tools/replay_events.py --input results/duplicate_events.jsonl
	python tools/replay_events.py --input results/duplicate_events.jsonl
