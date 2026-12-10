# Tenant Usage Meter

A backend service that records usage events for a multi-tenant SaaS product and lets each tenant query their own usage.

Stack: Python 3.12, FastAPI, PostgreSQL 16.

> Status: repository skeleton. Sections marked _TODO_ are filled in as the work lands.

## Quick start

Requires Docker with Compose v2.

```bash
docker compose up --build
```

This starts Postgres, applies pending migrations (a one-shot `migrate` service), then starts the API with 4 uvicorn workers.

- API: http://localhost:8000
- Health check: http://localhost:8000/health (503 if the database is unreachable)
- OpenAPI docs: http://localhost:8000/docs
- Postgres: `localhost:5432` (user/password/db `usage`, see `.env.example`)

To override defaults, copy `.env.example` to `.env` and edit it.

### Seeding

_TODO: command to load the 50M+ event dataset, expected runtime and disk size._

### Running locally without Docker

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows (source .venv/bin/activate on macOS/Linux)
pip install -e ".[dev]"
docker compose up -d db
python -m app.migrate
uvicorn app.main:app --reload
```

On Windows, prefer the Docker setup for running the API: psycopg's async driver does not work with Windows' default asyncio event loop.

### Tests and load tests

Integration tests run against the local Postgres (`docker compose up -d db`, then `python -m app.migrate`). They create throwaway tenants in that database.

```bash
pytest
```

_TODO: load test command (`loadtests/`)._

## Project layout

```
app/            FastAPI application
  api/          HTTP routes
  models/       database table definitions
  schemas/      request/response models
  services/     business logic and queries
  config.py     settings from environment
  db.py         connection pool
migrations/     schema migrations
seed/           dataset generation and bulk loading
loadtests/      concurrent read/write load tests
tests/          unit and integration tests
```

## API

_TODO: endpoints, request/response examples, how tenant isolation is enforced._

## Key decisions

The full design and the reasoning behind each choice are in [docs/DESIGN.md](docs/DESIGN.md).

_TODO: short summary once implemented._

## How we know it's fast

_TODO: hardware, dataset size, methodology, and measured numbers (write throughput, read latency p50/p95/p99, under concurrency)._

| Scenario | Concurrency | Throughput | p50 | p95 | p99 |
|----------|-------------|------------|-----|-----|-----|
| _TODO_   |             |            |     |     |     |

## What breaks first at 10x

_TODO: the first bottleneck as traffic and data grow 10x, the evidence for it, and the mitigation._

## With more time

_TODO._
