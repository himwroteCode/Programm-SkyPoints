# Thin wrappers around uv. On Windows without make, run the uv commands directly.
DB ?= skypoints.duckdb

.PHONY: install lint format test demo reset

install:
	uv sync

lint:
	uv run ruff check src tests scripts
	uv run ruff format --check src tests scripts

format:
	uv run ruff format src tests scripts
	uv run ruff check --fix src tests scripts

test: lint
	uv run pytest --cov --cov-report=term-missing

demo:
	uv run skypoints demo --db $(DB)

reset:
	uv run skypoints reset --db $(DB)
