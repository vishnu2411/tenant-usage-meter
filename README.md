# Tenant Usage Meter

A backend service that records usage events for a multi-tenant SaaS product and lets each tenant query their own usage.

Stack: Python 3.12, FastAPI, PostgreSQL 16.

Each tenant sends batches of usage events (`api_calls`, `compute_ms`, and so on) with an API key, and reads back exact totals by hour, day or month, or pages through its raw events. Ingest is idempotent, so retries never double count. The service was measured against 50M seeded events. Design and reasoning: [docs/DESIGN.md](docs/DESIGN.md). Every decision, with alternatives and trade-offs: [docs/DECISIONS.md](docs/DECISIONS.md).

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

- **Skewed tenants.** The top 1% of tenants send about 40% of events. The smallest still send about 10,000.
- **Skewed metrics.** Each tenant has 5 to 10 metrics, and a few of them carry most of the volume.
- **Realistic time patterns.** Traffic follows a daily curve, weekends are 40% quieter, and volume grows 50% over the period.
- **Properties.** 30% of events carry a small `properties` object.
- **Time-ordered ids.** Event ids are UUIDv7.

Rows are generated inside Postgres, so 50M rows never cross the network. The secondary index is rebuilt per partition after the load, finished months are sorted by tenant (see How we know it's fast), and the hourly rollups are computed in one pass.

These numbers were measured on a laptop with Docker Desktop (16 CPUs, 7.5 GB RAM):

| Phase | Time |
|---|---|
| Generate 50M events (8 parallel connections) | 18.8 min (44k events/s) |
| Rebuild secondary index on 11 partitions | 7.1 min |
| Hourly rollups (13.8M rows) | 3.6 min |
| Vacuum (freeze) and analyze | 5.2 min |
| **Total** | **35 min** |

The seed now also sorts finished months by tenant, one month at a time. When I did this by hand on the same data it took about 17 minutes in total, so expect a full seed to take nearly an hour.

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
  schemas/      request/response models
  services/     business logic and queries
  config.py     settings from environment
  db.py         connection pool
  security.py   API key generation, hashing and cache
  worker.py     rollup worker (leader-elected background task)
  migrate.py    migration runner
migrations/     numbered SQL migrations
seed/           dataset generation and bulk loading
loadtests/      k6 scenarios (read, write, mixed)
docs/           design document and decisions log
tests/          unit and integration tests
```

## API

Full interactive docs are at `/docs`. Tenants authenticate with `X-API-Key`. Admin endpoints use `X-Admin-Key`, set by `ADMIN_API_KEY`.

| Method and path | Who | Purpose |
|---|---|---|
| `POST /v1/tenants` | admin | Create a tenant. Returns its first API key, shown once |
| `POST /v1/tenants/{id}/api-keys` | admin | Issue another key, for rotation |
| `POST /v1/tenants/{id}/api-keys/revoke` | admin | Revoke a key. It stops working within `API_KEY_CACHE_TTL_S` (60 s) |
| `GET /v1/me` | tenant | Which tenant this key belongs to |
| `POST /v1/events` | tenant | Ingest a batch of 1 to 1,000 events |
| `GET /v1/usage` | tenant | Totals per metric by `hour`, `day` or `month` |
| `GET /v1/events` | tenant | Raw events in time order, with cursor pagination |
| `GET /health` | anyone | Liveness plus a database round trip. Returns 503 if the database is down |

```bash
# Create a tenant (local dev admin key from .env.example)
curl -s -X POST localhost:8000/v1/tenants -H "X-Admin-Key: dev-admin-key-change-me" \
     -H "Content-Type: application/json" -d '{"name": "acme"}'
# -> {"id": 1001, "name": "acme", "created_at": "...", "api_key": "tum_..."}

# Send events. event_id is the client's idempotency key, and UUIDv7 is recommended.
curl -s -X POST localhost:8000/v1/events -H "X-API-Key: tum_..." -H "Content-Type: application/json" -d '{
  "events": [{"event_id": "0193b5c2-7d1e-7a4b-9c3f-2b1e5d8a9f01", "metric": "api_calls",
              "quantity": 3, "timestamp": "2026-12-10T10:01:00Z", "properties": {"region": "eu"}}]}'
# -> 202 {"accepted": 1, "duplicates": 0}   (sending it again gives {"accepted": 0, "duplicates": 1})

# Daily usage for the last week, with days starting at midnight in Tokyo
curl -s "localhost:8000/v1/usage?granularity=day&tz=Asia/Tokyo&from=2026-12-04T00:00:00Z&to=2026-12-11T00:00:00Z" \
     -H "X-API-Key: tum_..."
# -> {"from": ..., "to": ..., "granularity": "day", "tz": "Asia/Tokyo",
#     "metrics": [{"metric": "api_calls", "total": {"quantity": 3, "events": 1},
#                  "buckets": [{"start": "2026-12-09T15:00:00Z", "quantity": 3, "events": 1}]}]}

# Raw events, 100 per page. Pass next_cursor back to get the next page.
curl -s "localhost:8000/v1/events?from=2026-12-09T00:00:00Z&to=2026-12-10T00:00:00Z&limit=100" -H "X-API-Key: tum_..."
```

**Ingest rules:**
- Timestamps need a time zone and must fall between 35 days ago and 5 minutes from now.
- `quantity` is a non-negative integer, in the metric's smallest unit.
- `properties` may be at most 1 KB.
- If any event is invalid, the whole batch is rejected with 422.

**Read limits:**
- `GET /v1/usage` widens `from` and `to` to whole hours. Its range is capped at 31 days for `hour` and 400 days otherwise.
- `GET /v1/events` is capped at 31 days per request and 1,000 events per page.

**Tenant isolation:**
- The tenant id comes only from the API key, resolved in one FastAPI dependency. No endpoint accepts a tenant id from the request.
- Every query filters on `tenant_id` first, and `tenant_id` leads every index.
- Tests check that one tenant can't see another's usage or events.

## Key decisions

The full design is in [docs/DESIGN.md](docs/DESIGN.md). [docs/DECISIONS.md](docs/DECISIONS.md) logs all 50 decisions, from step 1 to step 10, each with the alternatives considered, the trade-off and any later revision. The most important ones:

1. **Clients send batches, and each batch is one SQL statement.**
   - Up to 1,000 events per request go in through a single `INSERT ... SELECT FROM unnest(arrays)`, so there's one round trip and one commit per batch.
   - Per-request overhead dominates single-event writes, so batching is the biggest throughput lever.
2. **Idempotency comes from the client's `event_id`.**
   - The primary key is `(tenant_id, event_id, occurred_at)` with `ON CONFLICT DO NOTHING`, so retries are safe and usage can feed billing.
   - Trade-off: Postgres requires the partition key in unique keys, so resending the same id with a different timestamp counts as a new event.
3. **Raw events are split into monthly partitions by event time.**
   - Queries skip months outside their range, and retention is dropping a partition.
   - There are only two indexes on the raw table, because every index slows every insert.
   - There are no foreign keys on the hot path.
   - Columns are ordered to avoid padding, and metric names become integer ids.
4. **Writers append, and one worker merges.**
   - Each batch appends pre-aggregated rows to `usage_hourly_delta` in the same statement. Updating shared hourly counters directly would make all writers for a busy tenant queue on the same row locks.
   - A worker merges the appended rows into `usage_hourly` every second. It deletes and upserts in one transaction, so every row is counted exactly once, with no watermarks that could skip rows from transactions that commit out of order.
   - The worker runs in every app process, and a Postgres advisory lock elects one leader.
5. **Reads are exact and current.**
   - Usage queries read `usage_hourly` plus the not-yet-merged rows, through a covering index (index-only scans).
   - The cost depends on the number of hours in the range, not on how many events exist.
   - Event listing uses cursor pagination, so page 10,000 costs the same as page 1.
6. **Auth stays off the database.**
   - Keys are 256-bit random strings, and only their SHA-256 hash is stored.
   - Resolved keys are cached per worker for 60 s, so auth costs no query on the hot path. The trade-off is that a revoked key can keep working for up to 60 s.
7. **Plain SQL, no ORM.**
   - Partitioned DDL, data-modifying CTEs and `ON CONFLICT` read more clearly as SQL.
   - Migrations are numbered `.sql` files, applied by a 50-line runner under an advisory lock.
8. **One command starts everything, with nothing extra to run.**
   - Postgres and the API run with no Redis and no queue.
   - The section on 10x growth says when to add more pieces.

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

At 10x, the data is 500M events and traffic is about 200k events/s of writes plus about 10 times the reads. In order:

**1. Read CPU on long-range usage queries breaks first. This one is measured.**
- Reads already plateau at about 450 to 550 req/s with the machine's CPUs full.
- Postgres' share of that goes mostly to usage queries that sum many hourly rows. A 180-day monthly report for a big tenant sums tens of thousands of them.
- 10 times the reads needs about 10 times the CPU, so this is the first wall.
- 10 times the data barely changes the cost of a single query, because per-tenant cost depends on the time range. More tenants does mean more hourly rows overall.
- **Fixes:**
  - Add a daily rollup table maintained by the same worker. This cuts rows 24x for `day` and `month` queries.
  - Cache closed periods. Usage for a finished day never changes, so it can be cached per tenant and range.
  - Then add read replicas and more API instances.

**2. Postgres' single-node write path breaks next. This one is extrapolated from the measurements.**
- One node sustained 20k events/s alongside reads, and 50k events/s writes-only. 200k events/s is beyond what one Postgres node handles comfortably: every event costs a heap insert, two index inserts and WAL.
- Each monthly partition would hold about 80M rows. Its primary key index (about 3 GB+) and secondary index would stop fitting in memory.
- Once that happens, random UUIDv4 ids would turn every insert into a random disk read. UUIDv7 keeps inserts at the right-hand edge of each tenant's key range, which stays cached.
- The v4-versus-v7 gap is predicted, not seen. At today's size the index fits in memory, and the write tests showed no gap.
- **Fixes, in order:**
  1. Require UUIDv7.
  2. Switch to weekly partitions.
  3. Put PgBouncer in front, so more API instances can share connections.
  4. Add a log (Kafka or Redpanda) in front of ingest, so a write is acknowledged once it's in the log, and load it into Postgres with `COPY`. This changes the durability story, so it should be a deliberate choice.
  5. Shard by `tenant_id` (Citus), since every query already leads with it.

**3. Smaller things that would surface at the same time:**
- **Every usage query scans the not-yet-merged rows in full,** because that table has no index. That's fine at the measured backlog of under 1,000 rows. At 10 times the write rate, the backlog and the read rate both grow, so give the table a `(tenant_id)` index or merge more often.
- **The single rollup leader would merge about 10 times more rows per second.** It took about 30 ms per run at 20k events/s, so it still fits within its one-second interval. If needed, split it across `tenant_id % N` advisory locks.
- **Sorting finished months becomes a heavier monthly job,** and it should run as `pg_repack` so it doesn't lock the table.

## With more time

- **Meet the read target.**
  - Add the daily rollup table and the closed-period cache described above.
  - Measure again with the load generator on a separate machine, so it doesn't compete with the database for CPU.
  - Run 30- to 60-minute soak tests to catch effects from vacuum and checkpoints.
  - Find the cause of the one ~10-second stall seen under mixed load.
- **Operations.**
  - Prometheus metrics, including rollup lag and backlog, ingest rate and pool waits.
  - OpenTelemetry tracing.
  - A scheduled job to create partitions, drop old raw partitions while keeping hourly rollups, and `pg_repack` finished months.
- **Safety.**
  - Row-level security as a second isolation layer.
  - Per-tenant rate limits and quotas.
  - A cap on distinct metrics per tenant, so one tenant can't create unlimited metric names.
  - Instant key revocation across workers with `LISTEN/NOTIFY`.
- **Correctness edges.**
  - 15-minute buckets, so day boundaries are exact in half-hour time zones such as India.
  - Correction events (negative adjustments) for billing disputes.
- **Engineering.**
  - A separate test database. Tests currently leave throwaway tenants in the dev database.
  - CI running lint and tests on every push.
  - An end-to-end test of the full seed, including its sorting step.
  - A faster JSON encoder for large hourly responses.
