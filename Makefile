.PHONY: up down logs test fmt lint mypy migrate

up:
	@echo "Starting infrastructure..."
	docker compose -f infra/docker-compose.yml up -d

down:
	@echo "Stopping infrastructure..."
	docker compose -f infra/docker-compose.yml down

logs:
	@echo "Tailing logs..."
	docker compose -f infra/docker-compose.yml logs -f

test:
	@echo "Running tests..."
	PYTHONPATH=. .venv/bin/pytest

fmt:
	@echo "Formatting code..."
	.venv/bin/black .
	.venv/bin/ruff check --fix .

lint:
	@echo "Linting code..."
	.venv/bin/ruff check .

mypy:
	@echo "Running mypy..."
	.venv/bin/mypy .

migrate:
	@echo "Running database migrations..."
	.venv/bin/alembic upgrade head
