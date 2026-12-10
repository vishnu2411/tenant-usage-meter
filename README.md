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

Load tests use [k6](https://k6.io) in Docker against the seeded data, after seeding. Summaries are written to `loadtests/results/`.

```bash
docker compose --profile loadtest run --rm k6 run -e SCENARIO=read  -e READ_VUS=10 /loadtests/scenarios.js
docker compose --profile loadtest run --rm k6 run -e SCENARIO=write /loadtests/scenarios.js
docker compose --profile loadtest run --rm k6 run -e SCENARIO=mixed -e WRITE_RATE=40 -e READ_VUS=25 /loadtests/scenarios.js
```

`loadtests/scenarios.js` lists all options. Big tenants are picked as often as their share of traffic.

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

### Setup

- **Data:** 50M seeded events, 1,000 tenants, 180 days (see Seeding).
- **Hardware:** one Windows laptop, with Docker Desktop given 16 CPUs and 7.5 GB RAM.
- **Configuration:** Postgres, the API (4 uvicorn workers) and the k6 load generator all ran on that same machine and competed for CPU, so every number here is a floor, not a ceiling.
- **Run length:** each run lasted 40 to 60 seconds.
- **Read mix:**
  - 45% 30-day daily usage
  - 20% 7-day hourly usage
  - 10% 180-day monthly usage
  - 10% single-metric usage
  - 15% event pages of 100

### Results

| Scenario | Load | Throughput | p50 | p95 | p99 | Errors |
|---|---|---|---|---|---|---|
| Reads | 10 concurrent readers | 405 req/s | usage 21 ms, events 12 ms | usage 65 ms, events 31 ms | usage 105 ms, events 52 ms | 0 |
| Reads | 25 concurrent readers | 472 req/s | usage 48 ms, events 34 ms | usage 114 ms, events 72 ms | usage 158 ms, events 113 ms | 0 |
| Reads | 50 concurrent readers | 447 req/s | usage 106 ms, events 85 ms | usage 194 ms, events 153 ms | usage 240 ms, events 193 ms | 0 |
| Writes, batches of 500 (UUIDv4 ids) | 32 concurrent writers | **50,400 events/s** | 197 ms | 433 ms | 886 ms | 0 |
| Writes, batches of 500 (UUIDv7 ids) | 32 concurrent writers | 39,000 events/s | 188 ms | 1.12 s | 2.97 s | 0 |
| Mixed | 10k events/s + 25 readers | 9,825 events/s + ~300 reads/s | usage 68 ms, write 96 ms | usage 163 ms, write 248 ms | usage 229 ms, write 829 ms | 0 |
| Mixed | 20k events/s + 25 readers | **19,900 events/s** + ~220 reads/s | usage 100 ms, write 181 ms | usage 238 ms, write 436 ms | usage 336 ms, write 1.24 s | 0 |

**Rollup lag:** during the 20k events/s mixed run, the backlog of unmerged hourly rows peaked at 750 and was back to 0 when the run ended. Usage queries include that backlog, so totals are always exact.

### What the numbers show

- **Read throughput plateaus around 450 to 550 req/s because the laptop runs out of CPU.** At 25 readers the API used ~4 cores and Postgres ~6.5. Going from 4 to 8 API workers raised the plateau from about 470 to 550 req/s. Past that point, latency grows with concurrency rather than throughput.
- **Postgres spends most of its time on long-range usage queries.** A 180-day monthly report for a large tenant sums tens of thousands of hourly rows. This is the next optimization to make (see "With more time").
- **Ingest exceeds the 20,000 events/s target by about 2x.** In the write-only runs the k6 container itself used 6 to 10 cores. The UUIDv7 run was slower because generating those ids in k6 cost more client CPU, not because Postgres handled them worse. At this data size the current month's primary key index still fits in memory, so the v4-versus-v7 difference the design predicts doesn't show yet (see 10x).
- **One mixed run at 20k events/s had about 10 seconds of stalls.** Every query type briefly maxed out around 11 s, and the run sustained only 15.6k events/s. A rerun with identical settings was clean and is the one reported above. I didn't pin down the cause in the time box. The likely suspect is disk flushes in Docker Desktop's virtual disk under combined WAL and read I/O.

### Fixes the measurements drove

- **Index-only usage reads (migration 0003).** The first read run showed ~5 buffer reads per hourly row, because one tenant's rows were scattered across the table. Carrying `quantity` and `events` in the primary-key index lets Postgres answer from the index alone. Together with a query that aggregates before joining metric names, mean database time for usage queries dropped from 112 ms to 14 ms at 10 readers.
- **Closed months sorted by tenant.** Live ingest interleaves all tenants, so a page of 100 events for one tenant touched ~100 different pages on disk. Sorting each finished month by `(tenant_id, occurred_at)` cut a cold page from 103 disk reads and 49.5 ms to 5 reads and 0.75 ms. The seed does this with `CLUSTER`. In production it would be a monthly `pg_repack` job, which avoids long locks. The current month is left unsorted, as live ingest leaves it.
- **Evidence:** `pg_stat_statements` is enabled for per-query timings and buffer counts. `EXPLAIN (ANALYZE, BUFFERS)` was used to confirm each plan, including partition pruning (10 of 11 partitions skipped for an event page).

## What breaks first at 10x

_TODO: the first bottleneck as traffic and data grow 10x, the evidence for it, and the mitigation._

## With more time

_TODO._
