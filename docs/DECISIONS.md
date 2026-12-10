# Decisions log

Every significant decision made while building this service, in the order it was made. Each entry gives the choice, why it was made, the alternatives considered, and the trade-off accepted. Where measurements changed a decision, the entry says what happened and links to the fix.

The full design is in [DESIGN.md](DESIGN.md). The measured numbers are in the [README](../README.md#how-we-know-its-fast).

**Status values:**
- **Kept:** still in place as decided.
- **Revised:** changed after building or measuring. The entry says how.
- **Deferred:** intentionally left for later. The README's "With more time" covers it.

---

## Architecture and API (step 1)

### D1. Postgres and the API only: no queue, no cache, no separate worker service
- **Choice:** One FastAPI service and one PostgreSQL 16 database. The rollup worker runs inside the API processes.
- **Why:** The brief asks for one command to start everything. Every extra component needs its own justification and its own measurements. Postgres alone handled 20k events/s alongside reads in our tests.
- **Alternatives:**
  - Kafka or Redpanda in front of ingest
  - Redis for counters
  - TimescaleDB
  - A separate worker container
- **Trade-off:** Single-node limits. The README's 10x section says when a log and sharding become necessary.
- **Status:** Kept.

### D2. Tenants identified only by API key
- **Choice:** No endpoint accepts a tenant id from the request. One FastAPI dependency resolves the tenant from `X-API-Key`.
- **Why:** A tenant cannot ask for another tenant's data, even by mistake. Isolation holds by construction, not by remembering a check in every handler.
- **Alternatives:** Tenant id in the URL path plus an authorization check, or JWTs carrying a tenant claim.
- **Trade-off:** An admin who wants to read a tenant's usage has to use that tenant's key.
- **Status:** Kept.

### D3. Batch ingest of 1 to 1,000 events per request
- **Choice:** `POST /v1/events` takes a batch, and the whole batch is rejected with 422 if any event is invalid.
- **Why:**
  - Per-request overhead (HTTP, auth, transaction, commit fsync) dominates single-row inserts, so a batch of 500 costs about the same as one event.
  - All-or-nothing rejection means a client never has to work out which half of a batch was stored.
- **Alternatives:**
  - One event per request
  - Partial acceptance with per-event errors
- **Trade-off:** One bad event blocks its whole batch, so the client must fix it and resend.
- **Status:** Kept.

### D4. Client-generated `event_id` as the idempotency key
- **Choice:** Each event carries a UUID chosen by the client. Duplicates are skipped and reported as `duplicates`.
- **Why:** Retries are normal, and usage often feeds billing, so double counting is a bug.
- **Alternatives:**
  - Server-generated ids, which can't deduplicate retries
  - An idempotency key per request, which can't deduplicate an event resent in a different batch
- **Trade-off:** Clients must generate and keep ids. UUIDv7 is recommended (see D13).
- **Status:** Kept.

### D5. 202 Accepted for ingest
- **Choice:** Ingest returns 202, not 201.
- **Why:** The events are durable when we answer, but the hourly totals catch up a moment later. 202 says that honestly. Reads include pending deltas anyway (D35).
- **Alternatives:** 201 Created.
- **Status:** Kept.

### D6. Late-data window: 35 days back, 5 minutes ahead
- **Choice:** Timestamps outside this window are rejected.
- **Why:**
  - Bounds which partitions an insert can touch.
  - Keeps the default partition empty.
  - Catches clients with broken clocks.
- **Alternatives:**
  - Accept any timestamp
  - Accept only the current month
- **Trade-off:** Backfills older than 35 days need an admin path, which isn't built.
- **Status:** Kept.

### D7. Quantities as non-negative integers in the metric's smallest unit
- **Choice:** `quantity` is a `bigint` of at least 0, sent in units like milliseconds or bytes.
- **Why:** Exact arithmetic for billing with no float rounding. It's also smaller and faster to sum than `numeric`.
- **Alternatives:** `numeric` or floats.
- **Trade-off:** Clients convert units. Corrections (negative adjustments) aren't supported yet.
- **Status:** Kept. Corrections are deferred.

### D8. Cursor (keyset) pagination for raw events
- **Choice:** `GET /v1/events` returns an opaque `next_cursor` encoding `(occurred_at, event_id)`.
- **Why:** `OFFSET n` makes Postgres read and discard n rows, so deep pages get slower and slower. A cursor seeks straight to the next row, so every page costs the same.
- **Alternatives:** Page numbers with offset.
- **Trade-off:** No "jump to page 50". Clients can only walk forward.
- **Status:** Kept.

### D9. Bounded query ranges
- **Choice:**
  - Usage queries: at most 31 days at hourly granularity, 400 days otherwise.
  - Event listing: at most 31 days.
  - Event pages: at most 1,000 events.
- **Why:** Bounds the work any single request can cause.
- **Trade-off:** Clients split long ranges into several requests.
- **Status:** Kept.

---

## Data model (step 2)

### D10. Monthly range partitions on event time
- **Choice:** `usage_events` is partitioned by `occurred_at`, one partition per month, plus a `DEFAULT` partition as a safety net.
- **Why:**
  - Every read has a time range, so Postgres skips the months it doesn't need. Measured: 10 of 11 partitions skipped for an event page.
  - Retention becomes dropping a partition.
  - Vacuum and index builds work one month at a time.
- **Alternatives:**
  - No partitioning
  - Daily or weekly partitions
  - Hash partitioning by tenant
- **Trade-off:** About 8M rows per month at today's volume, which is few enough partitions to plan around. At 10x, weekly partitions are better (README, 10x section).
- **Status:** Kept.

### D11. Partition upkeep with a small SQL function instead of `pg_partman`
- **Choice:** `create_usage_events_partition()` and `ensure_usage_events_partitions()`. The rollup leader keeps partitions three months ahead.
- **Why:** `pg_partman` isn't in the stock Postgres image. Twenty lines of SQL do the job and are easy to read.
- **Alternatives:** `pg_partman`, or a cron job.
- **Status:** Kept.

### D12. Primary key `(tenant_id, event_id, occurred_at)`
- **Choice:** This is the idempotency guard.
- **Why:** Postgres requires the partition key in every unique constraint on a partitioned table, so `occurred_at` has to be part of it. Leading with `tenant_id` keeps each tenant's keys together.
- **Trade-off:** If a client resends the same `event_id` with a different timestamp, it's stored as a new event. This is documented.
- **Status:** Kept.

### D13. UUIDv7 recommended for event ids
- **Choice:** Any UUID is accepted. The docs and the seed use UUIDv7, which is time-ordered.
- **Why:** Random UUIDv4 keys land on random pages of the primary key index. Once that index outgrows memory, every insert can cost a random disk read. UUIDv7 inserts go to the right-hand edge of each tenant's key range, which stays cached.
- **Alternatives:** Requiring v7 now, or using server-side bigint ids.
- **Evidence:** At today's size, the write tests showed no v4-versus-v7 gap, because the index fits in memory. The benefit is predicted for 10x, not measured.
- **Status:** Kept. Requiring v7 is the first 10x fix.

### D14. Only two indexes on the raw table
- **Choice:** The primary key, plus `(tenant_id, occurred_at)` for listing events. No index exists for aggregates.
- **Why:** Every index slows every insert. Aggregates never touch the raw table (D35).
- **Status:** Kept.

### D15. No foreign keys on `usage_events`
- **Choice:** `tenant_id` and `metric_id` are not foreign keys.
- **Why:** An FK check costs a lookup per inserted row on the hot path. The tenant id always comes from a verified key, and the metric id from our own lookup.
- **Trade-off:** Integrity is guaranteed by the application, not the database.
- **Status:** Kept.

### D16. Metric names stored once, events carry an `integer` id
- **Choice:** A `metrics` table holds per-tenant names. Events store a 4-byte id.
- **Why:** Repeating a name like `"storage_gb_hours"` on 50M rows costs about 600 MB.
- **Alternatives:**
  - `text` on every row
  - `smallint` ids, which were first considered, but would cap the whole system at 32,767 metric definitions
- **Status:** Revised during step 1, from `smallint` to `integer`.

### D17. Columns ordered widest first
- **Choice:** 8-byte columns first, then 4-byte, then variable-length.
- **Why:** Avoids alignment padding on every row, a few bytes each that add up at 50M rows.
- **Status:** Kept.

### D18. Plain SQL migrations and a 50-line runner instead of Alembic
- **Choice:** Numbered `.sql` files in `migrations/versions`, applied in order by `python -m app.migrate`.
  - Each file runs in its own transaction.
  - Applied files are recorded in `schema_migrations`.
  - An advisory lock stops two processes migrating at once.
- **Why:** There's no ORM model to generate migrations from. Partitioned DDL, functions and storage settings read more clearly as SQL.
- **Alternatives:** Alembic with raw SQL operations.
- **Trade-off:** No automatic downgrade scripts.
- **Status:** Kept.

### D19. No ORM: psycopg 3 with raw SQL
- **Choice:** Async psycopg 3 with hand-written queries.
- **Why:**
  - The hot paths use `unnest` arrays, data-modifying CTEs and `ON CONFLICT ... RETURNING`, which are clearer as SQL.
  - psycopg 3 also has fast `COPY`, async pools and automatic prepared statements.
- **Alternatives:** SQLAlchemy (core or ORM), or asyncpg.
- **Status:** Kept. The empty `app/models` package was removed in step 10.

---

## App bootstrap (step 3)

### D20. One async connection pool per worker process
- **Choice:** 2 to 10 connections per uvicorn worker. A request waits at most 5 seconds for a connection before failing.
- **Why:**
  - Total connections stay under Postgres' `max_connections` of 100.
  - Failing fast beats hanging.
  - The pool opens at startup, so a bad database URL fails immediately.
- **Evidence:** At 100 concurrent readers, 22 of 16,855 requests hit that 5-second limit. This is reported as a capacity limit, not hidden.
- **Status:** Kept.

### D21. Migrations as a one-shot compose service
- **Choice:** A `migrate` service runs before `app`, and the app waits for it to succeed.
- **Why:** With several workers or replicas, only one process ever migrates. A failed migration stops the app from starting on a bad schema.
- **Alternatives:** Migrating in the app's startup code, or in the Dockerfile `CMD`.
- **Status:** Kept.

### D22. Four uvicorn workers, access logs off
- **Choice:** Defaults are `WEB_CONCURRENCY=4` and `--no-access-log`.
- **Why:** One Python process uses one core. A log line per request costs measurable throughput under load, and errors are still logged.
- **Evidence:** Eight workers raised the read plateau from about 470 to 550 req/s on the test laptop. The default stays at 4 so it works on smaller machines.
- **Status:** Kept.

### D23. Postgres tuned for heavy writes in `docker-compose.yml`
- **Choice:**
  - 1 GB `shared_buffers`
  - Larger, less frequent checkpoints: `max_wal_size` 8 GB, 15-minute timeout
  - `wal_compression=lz4`
  - `random_page_cost=1.1`
  - `pg_stat_statements` enabled
- **Why:** Fewer checkpoints and smaller WAL during bulk ingest. Per-query statistics to explain performance.
- **Trade-off:** These are sized for a laptop VM. Production would be sized to its hardware.
- **Status:** Kept.

### D24. `synchronous_commit` left on for the API
- **Choice:** A 202 means the events are on disk.
- **Why:** For billing data, losing the last fraction of a second of acknowledged events in a crash isn't worth roughly doubling small-batch throughput.
- **Exception:** The seed script turns it off, because a crashed seed is simply rerun.
- **Status:** Kept.

---

## Auth (step 4)

### D25. Random 256-bit API keys, stored only as SHA-256 hashes
- **Choice:** Keys look like `tum_` followed by 256 bits from the OS's secure random generator. The database stores only the hash, and the hash is the lookup key.
- **Why:**
  - A database leak exposes no usable keys.
  - Random keys can't be guessed from a dictionary, so a fast hash is safe.
  - bcrypt would add tens of milliseconds to every request.
  - The prefix makes a leaked key easy to spot.
- **Alternatives:** bcrypt or argon2, or storing keys in plain text.
- **Status:** Kept.

### D26. Per-worker key cache with a 60-second TTL
- **Choice:** Resolved keys are cached in memory. Unknown keys are cached for 5 seconds.
- **Why:**
  - Auth adds no database query on the hot path.
  - A client retrying a bad key can't flood Postgres.
- **Trade-off:** A revoked key can keep working for up to 60 seconds. This is configurable, and instant revocation with `LISTEN/NOTIFY` is deferred.
- **Status:** Kept.

### D27. Admin endpoints behind a separate admin key
- **Choice:**
  - `ADMIN_API_KEY` is compared in constant time.
  - The app refuses to start without one.
  - Compose supplies a local-dev default.
- **Why:** Tenants and keys need creating for the demo and the seed, and an open admin API must never ship by accident.
- **Alternatives:** A CLI-only admin path, or a full user and role system.
- **Status:** Kept.

### D28. The same 401 for a missing key and a wrong key
- **Choice:** Both get the same 401 and message.
- **Why:** Nothing tells a caller whether a key exists.
- **Status:** Kept.

---

## Ingestion (step 5)

### D29. One SQL statement per batch
- **Choice:** One statement does four things:
  1. `unnest` the column arrays into rows.
  2. `INSERT ... ON CONFLICT DO NOTHING RETURNING`.
  3. Pre-aggregate the new rows per metric and UTC hour.
  4. Append those to `usage_hourly_delta`.
- **Why:**
  - One round trip, one transaction.
  - Deltas are written only for rows that were actually inserted, so retries never inflate usage.
- **Alternatives:**
  - `COPY`, which is faster but can't do `ON CONFLICT`
  - A temp table per request, which costs more than it saves at batch sizes around 1,000
  - Separate statements
- **Evidence:** About 50,000 events/s writes-only, and 19,900 events/s alongside 25 readers.
- **Status:** Kept.

### D30. Writers append deltas and never update shared counters
- **Choice:** Each batch inserts pre-aggregated rows into an append-only table with no index.
- **Why:** If every request did `UPDATE usage_hourly SET quantity = quantity + x`, all writers for a busy tenant would queue on the same row lock for the current hour. Large tenants are exactly the ones that need to scale.
- **Alternatives:**
  - Direct upserts into hourly totals
  - Triggers
  - Aggregating from raw events at read time
- **Status:** Kept.

### D31. Metric name resolution through a per-worker cache
- **Choice:** Names are created on first use. A `(tenant, name)` to id map is kept in memory with no TTL, because ids never change.
- **Why:** After warm-up this costs no query. If two requests create the same name concurrently, a second lookup pass finds it.
- **Trade-off:** Nothing caps the number of distinct metric names per tenant. A cap is deferred.
- **Status:** Kept.

---

## Rollups (step 6)

### D32. Exactly-once rollups without watermarks
- **Choice:** One transaction does `DELETE` deltas `RETURNING` them, then upserts their sums into `usage_hourly`. Each transaction handles at most 50,000 rows.
- **Why:**
  - A crash does both or neither.
  - The common alternative ("process everything newer than the last id I saw") skips rows when concurrent transactions commit out of order. This design has no such gap.
  - It's correct even if two processes run it at once, which a test checks against totals computed from the raw events.
- **Alternatives:**
  - An id or timestamp watermark
  - Triggers
  - Materialized views refreshed periodically
- **Status:** Kept.

### D33. One leader across all processes, via an advisory lock
- **Choice:** The worker runs in every app process. A session-level `pg_try_advisory_lock` on a dedicated connection elects one leader. If it dies, another process takes over within 5 seconds.
- **Why:** This keeps the one-command start, with no extra service or coordinator. The lock is for efficiency, since correctness doesn't depend on it (D32).
- **Alternatives:** A separate worker container, or an external scheduler.
- **Status:** Kept.

### D34. Tests share the dev database and must never block on the leader lock
- **Choice:** Tests check delta plus hourly totals together, and use `pg_try_advisory_lock` only.
- **Why:** A test once blocked for 10 minutes on `pg_advisory_lock` while the running app's worker held it permanently. The bug was in the test, not the worker.
- **Status:** Fixed in step 6. A separate test database is deferred.

---

## Read API (step 7)

### D35. Usage is served from hourly totals plus pending deltas
- **Choice:** `GET /v1/usage` reads `usage_hourly` combined (`UNION ALL`) with `usage_hourly_delta`. Day and month buckets are computed from hourly rows at query time.
- **Why:**
  - Results are exact and include events sent a moment ago.
  - Cost depends on the number of hours in the range, not the number of events.
  - There's no second rollup to keep consistent.
- **Alternatives:**
  - Aggregating raw events
  - Serving only rolled-up data, which is up to a second stale
  - Separate daily and monthly tables
- **Trade-off:** Long ranges at day or month granularity sum many hourly rows. Measurements show this is the first read bottleneck (D49).
- **Status:** Kept. A daily rollup table is the top deferred item.

### D36. Time zones apply to day and month boundaries
- **Choice:** Hourly buckets are UTC. A `tz` parameter (IANA name) sets where days and months start.
- **Trade-off:** In zones with a 30- or 45-minute offset, such as India, the hour that straddles midnight counts in the day it starts in. 15-minute buckets would fix this and are deferred.
- **Status:** Kept.

### D37. One response shape
- **Choice:** The usage response always holds a list of metrics, with one entry when `metric` is given. Empty buckets are omitted.
- **Why:** Clients handle a single shape.
- **Status:** Revised from the single-metric example in the first design draft.

### D38. Optional filters as separate query versions
- **Choice:** For event listing, filters are written into one of four query texts, instead of `param IS NULL OR ...` conditions.
- **Why:** psycopg prepares repeated queries, and Postgres may then switch to a generic plan. A generic plan with "match anything if empty" filters can fall back to scanning past the index.
- **Status:** Kept.

---

## Seeding (step 8)

### D39. Generate rows inside Postgres
- **Choice:** Python plans exact events per hour. `INSERT ... SELECT FROM generate_series` then creates the rows, one day per task on 8 parallel connections.
- **Why:** 50M rows never cross the network or pass through Python. The run takes minutes instead of hours.
- **Alternatives:** Streaming rows from Python with `COPY`, or loading a CSV.
- **Evidence:** 50M events in 18.8 minutes, about 44k events/s.
- **Status:** Kept.

### D40. Realistic shape
- **Choice:**
  - Pareto tenant skew: the top 1% of tenants send about 40% of events.
  - Per-tenant metric skew.
  - A daily curve, with weekends 40% quieter.
  - 50% growth over the period.
  - 30% of events carry properties.
  - UUIDv7 ids.
- **Why:** Skew is what stresses indexes and rollups. Uniform data would flatter the numbers.
- **Evidence:** Measured: top 1% of tenants = 39.8% of events, biggest tenant 12.6M events, smallest 9,900.
- **Status:** Kept.

### D41. Bulk-load order
- **Choice:**
  1. Drop the secondary index, disable autovacuum, and load.
  2. Rebuild the index per partition in parallel and attach it.
  3. Build the rollups.
  4. `VACUUM (FREEZE, ANALYZE)`.
- **Why:**
  - Building an index once is several times faster than updating it 50M times.
  - Freezing avoids a later wraparound vacuum storm and sets the visibility map, which index-only scans need.
- **Status:** Kept.

### D42. Hourly totals built without their key, keyed once at the end
- **Choice:** Drop the `usage_hourly` primary key, run plain parallel `INSERT ... GROUP BY` per partition, then add the key once.
- **Why:** The first full run stalled for 45+ minutes in this step. Five parallel upserts were each inserting into one large primary key index at random positions. After the change the step took 3.6 minutes. `--reset` restores the key if a run dies midway.
- **Alternatives:** Per-day upserts, which the first version used. That meant re-scanning each partition 30 times.
- **Status:** Revised in step 8 after the stall.

### D43. Seed is guarded and resettable
- **Choice:** It refuses to run twice. `--reset` truncates all usage data, and `SEED_EVENTS` allows quick runs.
- **Why:** A second seed by accident would double the data.
- **Status:** Kept.

---

## Load tests and fixes (step 9)

### D44. k6 in Docker on the app's network
- **Choice:** `grafana/k6` under a compose profile. It picks large tenants as often as their share of traffic, and has read, write and mixed scenarios. In the mixed scenario writes arrive at a fixed rate, so read latency is measured under a known write load.
- **Why:**
  - Nothing to install.
  - k6's engine generates far more load than a Python tool.
  - Running on the Docker network avoids Windows port-forwarding overhead.
- **Alternatives:** Locust, or a custom Python client. A Python client was used once for an early smoke test.
- **Trade-off:** k6, the API and Postgres shared one laptop's CPUs, so every number is a floor. k6 itself used 6 to 10 cores in the write tests.
- **Status:** Kept.

### D45. Index-only usage reads with a covering primary key (migration 0003)
- **Choice:** `usage_hourly` primary key `(tenant_id, metric_id, hour) INCLUDE (quantity, events)`. The usage query now computes the tenant's metric ids once and aggregates before joining names back.
- **Why:** The first read test showed about 5 page reads per hourly row, because one tenant's rows are scattered across the table. The old query also re-scanned its union once per metric.
- **Evidence:** Mean database time for usage queries fell from 112 ms to 14 ms at 10 readers.
- **Trade-off:** Rollup updates can no longer be HOT updates, because an indexed column changes. That's cheap, because only the rollup worker writes this table.
- **Alternatives:**
  - `CLUSTER` on `usage_hourly`, which degrades as new rows arrive
  - A daily rollup, still planned
- **Status:** Revised in step 9.

### D46. Finished months sorted by tenant
- **Choice:** `CLUSTER` each closed monthly partition on `(tenant_id, occurred_at)`. The current month stays as live ingest leaves it, so measurements stay honest.
- **Why:** Live ingest interleaves all tenants, so a page of 100 events for one tenant touched about 100 different pages on disk.
- **Evidence:** One cold page went from 103 disk reads and 49.5 ms to 5 reads and 0.75 ms.
- **Trade-off:** `CLUSTER` locks the partition while it rewrites, which is fine in a seed. Production would use a monthly `pg_repack` job.
- **Status:** Revised in step 9.

### D47. Sort months one at a time
- **Choice:** The seed clusters partitions sequentially, with 256 MB of sort memory.
- **Why:** Clustering six months in parallel exhausted the 7.5 GB Docker VM. A Postgres backend died and the server restarted. No data was lost, but the work was rolled back. (The parallel attempt also wrapped `VACUUM` in the same transaction, which failed on its own.)
- **Status:** Revised in step 9. The seed's sequential step hasn't been run end to end yet. The live data was sorted with the same SQL by hand.

### D48. Report what was measured, including misses
- **Choice:** The README reports the missed read target (p95 under 50 ms at 100 readers), the CPU plateau, the pool timeouts and one unexplained ~10-second stall in a mixed run, alongside the good results.
- **Why:** The brief asks how we know the system is fast, and the honest answer includes where it isn't yet.
- **Status:** Kept.

---

## Write-up (step 10)

### D49. What breaks first at 10x: reads, then writes
- **Choice:** The README ranks read CPU on long-range usage queries first, the single-node write path second, and smaller items third.
- **Why:** The design originally predicted the write path would break first. The measurements showed reads hit the wall earlier: the CPU was full at about 500 reads/s, while writes had headroom at 2.5 times the target.
- **Status:** Revised from the design's original hypothesis.

### D50. Deferred work
- **Choice:** Listed in the README under "With more time".
- **Main items:**
  - daily rollups and caching closed periods
  - load testing from a separate machine, plus soak tests
  - row-level security
  - per-tenant rate limits and a metric cap
  - instant key revocation
  - observability
  - a separate test database
  - CI
- **Why:** These were the 6 to 8 hour time box's cut line. Each one is either a measured next step or a hardening item that doesn't change the core design.
