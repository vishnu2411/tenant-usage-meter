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

With the stack running:

```bash
docker compose --profile seed run --rm seed
```

This loads 50M events from 1,000 tenants over the last 180 days. The tenant API keys are written to `seed/output/api_keys.csv`, which the load tests use. It refuses to run twice. Use `docker compose --profile seed run --rm seed python seed/seed.py --reset` to wipe all usage data and reseed. Set `SEED_EVENTS=1000000` for a quick run.

The data is shaped to stress the system the way real traffic would:

- **Skewed tenants.** The top 1% of tenants send about 40% of events. The smallest still send a few hundred.
- **Skewed metrics.** Each tenant has 5 to 10 metrics, and a few of them carry most of the volume.
- **Realistic time patterns.** Traffic follows a daily curve, weekends are 40% quieter, and volume grows 50% over the period.
- **Properties.** 30% of events carry a small `properties` object.
- **Time-ordered ids.** Event ids are UUIDv7.

Rows are generated inside Postgres, so 50M rows never cross the network. The secondary index is rebuilt per partition after the load, and the hourly rollups are computed in one pass.

These numbers were measured on a laptop with Docker Desktop (16 CPUs, 7.5 GB RAM):

| Phase | Time |
|---|---|
| Generate 50M events (8 parallel connections) | 18.8 min (44k events/s) |
| Rebuild secondary index on 11 partitions | 7.1 min |
| Hourly rollups (13.8M rows) | 3.6 min |
| Vacuum (freeze) and analyze | 5.2 min |
| **Total** | **35 min** |

Sizes: `usage_events` is 4.7 GB of table plus 4.9 GB of indexes. `usage_hourly` is 1.7 GB. The whole database is 11 GB.

The hourly rollup has 13.8M rows for 50M events, because long-tail tenants rarely send more than one event per metric per hour. The rollup barely shrinks small tenants. It matters for large ones: the biggest tenant has 12.6M events but at most 744 hourly rows per metric in a 31-day window.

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
