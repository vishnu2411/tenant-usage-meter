# Design: Tenant Usage Meter

Status: implemented. This was written before any code. Section 13 lists what changed once the system was built and measured. [DECISIONS.md](DECISIONS.md) logs every decision with alternatives and trade-offs, and the README has the measured numbers.

## 1. Goals and assumptions

**What the service does.** Tenants send usage events, such as "tenant 42 made 3 API calls at 10:01". Each tenant can then ask "how much of metric X did I use between A and B, by hour or day?" and can list its raw events.

**Assumptions** (the brief leaves these open, so I state them):

| Assumption | Value used for design and seeding |
|---|---|
| Tenants | ~1,000, with a heavy skew: the top 1% produce ~40% of events |
| Metrics per tenant | 5 to 10 named counters (`api_calls`, `storage_gb_hours`, `seats`, ...) |
| History seeded | 6 months, 50M+ events |
| Write pattern | Clients send batches. Retries happen, so the same event can arrive twice |
| Read pattern | Mostly aggregates over a time range. Occasionally raw events for auditing |
| Freshness | A tenant should see an event in its aggregates within ~1 to 2 seconds |
| Correctness | Usage often feeds billing, so double counting is a bug |

**Non-goals for the time box:** user accounts and UI, billing and pricing, multi-region deployment, a message broker.

## 2. Architecture at a glance

```
client ──HTTP──▶ FastAPI (uvicorn, N workers)
                    │  one INSERT per batch (events + per-batch deltas)
                    ▼
              PostgreSQL 16
                ├─ usage_events          (partitioned by month, raw, append-only)
                ├─ usage_hourly_delta    (append-only per-batch pre-aggregates)
                └─ usage_hourly          (rolled-up totals: tenant × metric × hour)
                    ▲
       rollup worker (inside the app, one active instance via advisory lock)
       every ~1s: move deltas into usage_hourly in one transaction
```

There is one deployable app and one database. No Redis and no Kafka: each extra component needs its own justification and its own measurements, and Postgres alone can meet the brief. Section 10 says when a queue becomes necessary.

## 3. API

All endpoints are versioned under `/v1`. The tenant is identified by its API key and never by a URL or body field, so a tenant cannot ask for another tenant's data even by mistake.

| Method and path | Purpose |
|---|---|
| `POST /v1/events` | Ingest a batch of 1 to 1,000 events |
| `GET /v1/usage` | Aggregated usage over a time range |
| `GET /v1/events` | Raw event listing with cursor pagination |
| `POST /v1/tenants` | Admin only: create a tenant and issue an API key (needed for the demo and the seed) |
| `GET /health` | Liveness, including a database round trip |

### 3.1 `POST /v1/events`

```http
POST /v1/events
X-API-Key: tum_live_...
Content-Type: application/json

{
  "events": [
    {
      "event_id": "0193b5c2-7d1e-7a4b-9c3f-2b1e5d8a9f01",
      "metric": "api_calls",
      "quantity": 3,
      "timestamp": "2026-12-10T10:01:00Z",
      "properties": {"endpoint": "/search", "region": "eu"}
    }
  ]
}
```

Response `202 Accepted`: `{"accepted": 998, "duplicates": 2}`.

- **Why batches:** per-request overhead (HTTP, auth, transaction, fsync on commit) dominates single-row inserts. One batch of 500 costs about the same as one row, so batching is the biggest single throughput lever. Single events are still allowed as a batch of one.
- **Why the client sends `event_id`:** it is the idempotency key. A retried batch inserts nothing new and reports duplicates. UUIDv7 (time-ordered) is recommended in the docs because it makes the unique index much cheaper (see 4.3), but any UUID is accepted.
- **Validation:** `quantity` is a non-negative integer (fractional units are sent in the metric's smallest unit, such as milliseconds or bytes, which avoids float rounding in billing). `timestamp` may be at most 5 minutes in the future and at most 35 days in the past (the late-data window). `properties` is optional and capped at 1 KB.
- **Why 202 rather than 201:** the events are durable when we answer (the transaction has committed), but the aggregates will catch up within about a second. 202 states that honestly.

### 3.2 `GET /v1/usage`

`GET /v1/usage?metric=api_calls&from=2026-11-01T00:00:00Z&to=2026-12-01T00:00:00Z&granularity=day`

- `metric` is optional. Leaving it out returns all metrics, grouped.
- `granularity` is `hour`, `day` or `month`. A `tz` parameter (IANA name, default UTC) controls where day boundaries fall.
- The maximum range is 31 days for `hour` and 400 days for `day` and `month`, which keeps the cost of any single request bounded.

Response:

```json
{
  "from": "2026-11-01T00:00:00Z",
  "to": "2026-12-01T00:00:00Z",
  "granularity": "day",
  "tz": "UTC",
  "metrics": [
    {
      "metric": "api_calls",
      "total": {"quantity": 5129981, "events": 1700023},
      "buckets": [
        {"start": "2026-11-01T00:00:00Z", "quantity": 182311, "events": 60104}
      ]
    }
  ]
}
```

The response always holds a list of metrics, with one entry when `metric` is given, so clients handle a single shape. Buckets with no usage are omitted.

### 3.3 `GET /v1/events`

`GET /v1/events?from=...&to=...&metric=api_calls&limit=500&cursor=...`

Keyset pagination on `(occurred_at, event_id)`. The cursor is an opaque base64 of the last row's key. Offset pagination is not used, because `OFFSET 1000000` makes Postgres read and discard a million rows.

## 4. Data model

### 4.1 Tables

```sql
tenants      (id bigint identity PK, name text, created_at timestamptz)
api_keys     (key_hash bytea PK, tenant_id bigint FK, created_at, revoked_at)
metrics      (id integer identity PK, tenant_id bigint, name text, UNIQUE(tenant_id, name))

usage_events (                              -- PARTITION BY RANGE (occurred_at), monthly
  tenant_id   bigint      NOT NULL,
  occurred_at timestamptz NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  event_id    uuid        NOT NULL,
  quantity    bigint      NOT NULL,
  metric_id   integer     NOT NULL,
  properties  jsonb,
  PRIMARY KEY (tenant_id, event_id, occurred_at)
)

usage_hourly_delta (tenant_id, metric_id, hour, quantity, events)   -- no PK, append only
usage_hourly       (tenant_id, metric_id, hour, quantity bigint, events bigint,
                    PRIMARY KEY (tenant_id, metric_id, hour))
```

### 4.2 Decisions and why

- **API keys are stored as SHA-256 hashes.** A database leak does not leak usable keys. API keys are long random strings, so a fast hash is enough (no bcrypt needed). Resolved keys are cached in the app for 60 seconds, so auth adds no database round trip on the hot path.
- **Metric names become an `integer` id.** Metric names are scoped per tenant. At 50M rows, storing `"storage_gb_hours"` on every row costs ~17 bytes against 4 bytes for the id, roughly 600 MB. A `smallint` would save 2 more bytes but caps the system at 32,767 metric definitions across all tenants, which is too low. Unknown metric names are created on first use and cached in the app.
- **Columns are ordered by width** (8-byte columns first, then 4-byte and variable-length ones) to avoid alignment padding. This saves a few bytes per row, which matters at 50M rows.
- **`quantity` is `bigint`, not `numeric`.** It is faster to sum, smaller, and exact (see the validation note in 3.1).
- **No foreign keys on `usage_events`.** An FK check on every insert costs a lookup per row, and the tenant id always comes from a verified API key anyway.
- **`received_at` is kept** (8 bytes per row) because it separates "when it happened" from "when we learned about it". That is necessary for debugging late data and for measuring ingest lag.

### 4.3 Partitioning and indexes

**Monthly range partitions on `occurred_at`.**

- Every read has a time range, so Postgres skips the months it does not need (partition pruning).
- Retention becomes `DROP TABLE` of an old partition: instant, with no `DELETE` and no vacuum storm.
- Each partition's indexes stay small enough to stay in memory, and vacuum works on one month at a time.
- Monthly rather than daily: at ~8M rows a month there are few partitions to plan around. At 10x the data, weekly partitions become the better choice (section 10).
- Partitions are created ahead of time: migrations create the past 6 and next 3 months, and the rollup worker creates the next month when needed. A `DEFAULT` partition catches anything outside the range so that an insert never fails on a missing partition. `pg_partman` would do this, but it is not in the stock Postgres image, so a 20-line SQL function is simpler.

**Only two indexes on the raw table,** because every index adds cost to every insert:

1. **Primary key `(tenant_id, event_id, occurred_at)`.** This enforces idempotency. Postgres requires the partition key in any unique constraint, so `occurred_at` is included. A retry carries the same timestamp, so deduplication still works. The known limit: a client that resends the same `event_id` with a different timestamp is treated as a new event. This is documented.
2. **`(tenant_id, occurred_at)`.** This serves `GET /v1/events`, for one tenant over a time range in time order.

No index exists for aggregate queries, because those never touch the raw table (section 6).

**The UUID trade-off.** Random UUIDv4 keys land on random pages of the primary key index. Once that index is larger than memory, every insert can cost a random disk read. UUIDv7 keys are mostly increasing, so inserts touch the right-hand edge of the index, which stays in cache. The seed uses UUIDv7, the docs recommend it, and the load test measures both.

## 5. Write path

One request becomes **one SQL statement in one transaction:**

```sql
WITH input AS (
  SELECT * FROM unnest($1::uuid[], $2::integer[], $3::bigint[], $4::timestamptz[], $5::jsonb[])
         AS t(event_id, metric_id, quantity, occurred_at, properties)
), inserted AS (
  INSERT INTO usage_events (tenant_id, event_id, metric_id, quantity, occurred_at, properties)
  SELECT $6, event_id, metric_id, quantity, occurred_at, properties FROM input
  ON CONFLICT DO NOTHING
  RETURNING metric_id, occurred_at, quantity
)
INSERT INTO usage_hourly_delta (tenant_id, metric_id, hour, quantity, events)
SELECT $6, metric_id, date_trunc('hour', occurred_at), sum(quantity), count(*)
FROM inserted GROUP BY 1, 2, 3
RETURNING events;
```

Why this shape:

- **`unnest` of arrays** sends the whole batch in one round trip with a fixed-size statement that Postgres can prepare once. `COPY` is faster for bulk loads but cannot do `ON CONFLICT`, and a temp table per request costs more than it saves at batch sizes of around 1,000.
- **`ON CONFLICT DO NOTHING ... RETURNING`** gives idempotency and the "how many were new" count in the same statement.
- **Deltas are written only for rows that were actually inserted,** so a retried batch never double counts in aggregates.
- **Deltas are appended, never updated.** This is the key concurrency decision. If every request did `UPDATE usage_hourly SET quantity = quantity + x` directly, all concurrent writers for a busy tenant would queue on the same row lock for the current hour. A large tenant is exactly the case that has to scale. Append-only deltas have no lock contention between writers.

**Durability:** `synchronous_commit` stays `on`, so a 202 means the data is on disk. Turning it off would roughly double small-batch throughput but could lose the last fraction of a second of acknowledged events in a crash. For billing data, that trade is not worth it by default. It is noted as a tuning option.

**App and pool sizing:** uvicorn runs one worker per CPU core. Each worker has an async psycopg pool of about 10 connections. The total stays below what Postgres handles well (roughly 2 to 4 times its core count of active connections). Above that, PgBouncer is the answer (section 10).

## 6. Rollups and read path

### 6.1 Rollup worker

Every second, in one transaction:

```sql
WITH moved AS (DELETE FROM usage_hourly_delta RETURNING *)
INSERT INTO usage_hourly (tenant_id, metric_id, hour, quantity, events)
SELECT tenant_id, metric_id, hour, sum(quantity), sum(events) FROM moved GROUP BY 1, 2, 3
ON CONFLICT (tenant_id, metric_id, hour) DO UPDATE
  SET quantity = usage_hourly.quantity + EXCLUDED.quantity,
      events   = usage_hourly.events   + EXCLUDED.events;
```

- **Exactly-once without watermarks.** Deleting the deltas and applying them happen in the same transaction, so a crash either does both or neither. The common alternative, "aggregate events newer than the last processed id or timestamp", misses rows when transactions commit out of order. This design avoids that problem.
- **Only one writer touches `usage_hourly`,** so there is no row-lock contention there either.
- **One active worker across all app replicas,** using `pg_try_advisory_lock`. If its process dies, another replica takes over on its next tick.
- **It runs inside the app process** as an asyncio task. That keeps "one command to start" true. A separate container would be easy if it ever needs its own scaling.

### 6.2 Serving `GET /v1/usage`

The query reads `usage_hourly` plus any not-yet-rolled-up rows in `usage_hourly_delta` for that tenant, so results are **exact and current** rather than "up to a second stale":

```sql
SELECT date_trunc($gran, hour AT TIME ZONE $tz) AS bucket, sum(quantity), sum(events)
FROM (
  SELECT hour, quantity, events FROM usage_hourly
   WHERE tenant_id = $1 AND metric_id = $2 AND hour >= $from AND hour < $to
  UNION ALL
  SELECT hour, quantity, events FROM usage_hourly_delta
   WHERE tenant_id = $1 AND metric_id = $2 AND hour >= $from AND hour < $to
) s GROUP BY 1 ORDER BY 1;
```

- A 31-day range at hourly granularity reads at most 744 rows from the primary key index, whatever the tenant's event volume. A tenant with 10M events costs the same as one with 10.
- `day` and `month` are computed from `hour` at query time. A 400-day range is 9,600 rows, which is still trivial, so no separate daily table is needed. That avoids a second rollup to keep consistent.
- **Time zones:** hourly buckets are UTC, and day boundaries are computed in the requested time zone. Zones with 30- or 45-minute offsets (India, Nepal) would need 15-minute buckets to be exact. That limit is documented, and it is listed as a with-more-time item.
- **Range filters on `from` and `to`** must be whole hours for aggregate queries. The API rounds them and says so in the response.

### 6.3 Serving `GET /v1/events`

```sql
SELECT ... FROM usage_events
 WHERE tenant_id = $1 AND occurred_at >= $from AND occurred_at < $to
   AND (occurred_at, event_id) > ($cursor_ts, $cursor_id)
 ORDER BY occurred_at, event_id LIMIT $limit;
```

This uses the `(tenant_id, occurred_at)` index with partition pruning, and the cost depends on `limit` rather than on how deep the page is.

## 7. Tenant isolation

- The tenant id comes only from the API key, which is resolved in a FastAPI dependency. Handlers cannot run without it.
- Every query function in `app/services` takes `tenant_id` as a required first argument, and `tenant_id` is the leading column of every index. Isolation is enforced by construction, and it is also what makes the queries fast.
- Tests assert that tenant A's key cannot see tenant B's events or usage.
- **Row-level security** would add defense in depth if a future query ever forgot its tenant filter. It is not used now, because it requires setting a session variable per transaction and a separate role for the rollup worker. It is listed for "with more time", with the reasoning.

## 8. Seeding 50M+ events

**Generate in SQL rather than in Python.** A script creates 1,000 tenants and their API keys and metrics, then runs one `INSERT ... SELECT FROM generate_series(...)` per monthly partition, several partitions in parallel. The data never passes through Python. That makes it roughly 10 times faster than streaming rows from a Python process, and the seed finishes in minutes instead of an hour.

The data is realistic in the ways that affect performance:

- **Tenant skew:** a Pareto-style distribution (`floor(n * random() ^ 3)`), so a few tenants are very large. Large tenants are the ones that stress indexes and rollups.
- **Daily and weekly cycles:** fewer events at night and on weekends.
- **Metric mix:** a few metrics take most of the volume.
- **Properties:** about 30% of events have a small `properties` object.
- **UUIDv7 event ids** generated from `occurred_at`.

**Order of work:** load with secondary indexes dropped, build the indexes afterwards, fill `usage_hourly` with one `GROUP BY` over the raw data, then `ANALYZE`. Building an index once after the load is several times faster than updating it 50M times.

**Size estimate:** ~85 bytes per row on the heap plus ~40 bytes per row per index, which comes to roughly **8 to 10 GB** for 50M rows. The README will state the measured size, and the seed size is configurable (`SEED_EVENTS=5_000_000` for a quick run).

## 9. How we will know it's fast

1. **Load tests with k6.** It runs in Docker with nothing to install, and its Go-based engine can generate far more load than a Python tool on the same laptop. Locust stays available as a dev dependency but is not the measuring tool.
2. **Scenarios,** each run against the full 50M dataset at several concurrency levels:
   - write only: batches of 100 and 1,000, measured in events per second
   - read only: `/v1/usage` with a realistic mix of tenants (weighted toward large ones), metrics and ranges
   - mixed: concurrent writes and reads, which is what the brief asks for
3. **Recorded for each run:** throughput, p50, p95 and p99 latency, error rate, rollup lag, and the hardware used.
4. **Database evidence:** `EXPLAIN (ANALYZE, BUFFERS)` for every hot query, kept in `docs/`, and `pg_stat_statements` for where time is spent. This shows why it is fast, not just that it is.
5. **Targets** stated up front, so the numbers can be judged:
   - ingest: at least 20,000 events per second sustained on a laptop with batches of 500
   - `GET /v1/usage`: p95 under 50 ms at 100 concurrent readers while writes are running
   - rollup lag: under 2 seconds during peak writes

Postgres gets modest tuning in `docker-compose.yml` for a write-heavy workload: `shared_buffers`, `max_wal_size`, `checkpoint_timeout`, `wal_compression`, and more aggressive autovacuum on the delta table, which churns constantly. Each setting will have a one-line reason next to it.

## 10. What breaks first at 10x

This is my hypothesis now. The load tests in step 9 will confirm or correct it, and the README will report which.

At 10x (500M events, 10 times the write rate), **the write path breaks first, at the primary key index of the current month's partition.**

- At about 80M rows a month, that index (~3 GB) no longer fits in memory on a typical instance. With random UUIDv4 ids, each insert then costs a random disk read, and throughput falls off a cliff rather than degrading gradually.
- At the same time, WAL volume grows by 10 times and checkpoints start limiting throughput.

In order of what to do:

1. Require time-ordered ids (UUIDv7) and switch to weekly partitions, so the hot part of the index stays small and cached.
2. Put PgBouncer in front of Postgres to hold more app instances on the same database connections.
3. Move to a bigger instance with faster disks. Read replicas help `GET /v1/events` but are not the bottleneck.
4. If writes still saturate one node, put a log in front (Kafka or Redpanda) so that ingest acknowledges after the log write, then load into Postgres in large `COPY` batches. This changes the durability story, so it is a deliberate step, not a default.
5. Beyond one node: shard by `tenant_id` (Citus), since every query already leads with it.

**Things that will not break first, and why:**

- **`GET /v1/usage`.** Its cost depends on the time range, not on data volume.
- **The rollup worker.** At 10 times the rate it merges 10 times more delta rows per second, which is still small. If it ever falls behind, it can be split by `tenant_id % N` across N advisory locks.

## 11. Build plan

One step at a time, each one commit or a few small ones, each explained:

1. **Design** (this document)
2. App bootstrap: settings, connection pool, `/health`, and Postgres tuning in compose
3. Schema and migrations: a small runner for numbered `.sql` files (not Alembic, because there are no ORM models to autogenerate from and partitioned DDL is clearer in plain SQL), tables, and partition management
4. Tenants, API keys and auth
5. `POST /v1/events`
6. Rollup worker
7. `GET /v1/usage` and `GET /v1/events`
8. Seed script (50M+)
9. Load tests and measurements
10. README write-up: setup, decisions, numbers, 10x, and what I'd do with more time

Tests are written with each step rather than at the end.

## 12. With more time

- Row-level security as a second isolation layer
- 15-minute buckets for exact half-hour time zones
- Per-tenant rate limits and quotas
- Metrics and tracing (Prometheus, OpenTelemetry) and an ingest-lag alert
- A load-test run on cloud hardware alongside the laptop numbers
- Retention jobs that drop old raw partitions while keeping hourly rollups forever

## 13. What changed after building and measuring

- **The `usage_hourly` primary key now carries `quantity` and `events` (migration 0003).** Under load, each hourly row cost a separate visit to the table, because one tenant's rows were scattered across it. With the totals in the index, usage reads are index-only. The cost is that rollup updates can no longer be HOT updates, which is cheap because only the rollup worker writes this table.
- **Finished months are sorted by `(tenant_id, occurred_at)`.** Live ingest interleaves tenants, so one page of events touched about 100 pages on disk. Sorting a finished month cut that to 5. The seed does this with `CLUSTER`, one month at a time. In production it would be `pg_repack`.
- **The rollup table is larger than expected:** 13.8M hourly rows for 50M events. Small tenants rarely send more than one event per metric per hour. The rollup still bounds per-tenant query cost, but it compresses only big tenants.
- **The read target was missed on the test machine.** Section 9 aimed for p95 under 50 ms at 100 concurrent readers. Measured on one laptop that also ran the load generator, p95 was 65 ms at 10 readers, and throughput plateaued at about 500 req/s with the CPU full. The next step is a daily rollup table; see the README.
- **The 10x hypothesis was revised.** Section 10 predicted the write path would break first. The measurements show that read CPU on long-range usage queries hits the wall first. The write-path risk still stands as the second item.
- **The usage response always holds a list of metrics** (section 3.2 shows the final shape). `metrics.id` is an `integer`, not a `smallint`.
