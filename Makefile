SHELL := /usr/bin/env sh

.PHONY: env pull-state pull-db

env:
	@if [ ! -f .env ]; then cp .env.example .env; echo "Created .env from .env.example"; fi

# The cluster's asset values into DAGSTER_HOME/storage (read-only key in .env).
pull-state:
	uv run python scripts/pull_state.py

# The cluster's feed-id and history tables into the local Postgres container.
pull-db:
	scripts/pull-db.sh
