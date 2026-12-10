"""Seed a realistic dataset: many tenants, skewed volumes, daily/weekly cycles.

Usage (via Docker):  docker compose --profile seed run --rm seed
Options via env:     SEED_EVENTS (50_000_000), SEED_TENANTS (1000), SEED_DAYS (180),
                     SEED_WORKERS (8). Add --reset to wipe all usage data first.

Design (see docs/DESIGN.md section 8):
- Python only plans the work. Rows are generated inside Postgres with
  generate_series, so 50M events never cross the network.
- The number of events per hour is planned up front from a daily and weekly
  curve plus slow growth, so the total is exact and the shape is realistic.
- Tenant volumes are heavily skewed (a few huge tenants, a long tail), and so
  are metrics within a tenant.
- event_ids are UUIDv7 (time-ordered), as the API recommends for clients.
- The secondary index is dropped during the load and rebuilt per partition in
  parallel afterwards; hourly rollups are computed in one pass at the end.
"""

import csv
import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app.security import generate_api_key, hash_api_key  # after sys.path setup

EVENTS = int(os.environ.get("SEED_EVENTS", "50000000"))
TENANTS = int(os.environ.get("SEED_TENANTS", "1000"))
DAYS = int(os.environ.get("SEED_DAYS", "180"))
WORKERS = int(os.environ.get("SEED_WORKERS", "8"))
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://usage:usage@localhost:5432/usage")
OUTPUT = Path(__file__).resolve().parent / "output"

# Tenant skew: tenant rank = floor(T * random()^SKEW). With 5, the top 1% of
# tenants produce ~40% of events and the smallest still get some.
TENANT_SKEW = 5
# (metric name, max quantity per event). Tenants use the first 5 to 10.
METRICS = [
    ("api_calls", 10), ("compute_ms", 5_000), ("egress_bytes", 5_000_000),
    ("storage_gb_hours", 50), ("seats", 3), ("ingest_bytes", 2_000_000),
    ("queries", 20), ("gpu_seconds", 600), ("emails_sent", 100),
    ("webhooks", 25),
]
SECONDARY_INDEX = "usage_events_tenant_time_idx"


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def hour_weight(t: datetime) -> float:
    """Relative traffic for one UTC hour: daily curve, quieter weekends, growth."""
    daily = 0.35 + 0.65 * max(0.0, math.sin((t.hour - 6) / 24 * 2 * math.pi)) ** 1.5
    weekly = 0.6 if t.weekday() >= 5 else 1.0
    return daily * weekly


def plan_hours(end: datetime) -> dict[datetime, list[tuple[datetime, int]]]:
    """Exact events per hour over DAYS days, grouped by UTC day."""
    start = end - timedelta(days=DAYS)
    hours = [start + timedelta(hours=i) for i in range(DAYS * 24)]
    weights = [hour_weight(h) * (1 + 0.5 * i / len(hours)) for i, h in enumerate(hours)]  # +50% growth
    total_w = sum(weights)
    exact = [EVENTS * w / total_w for w in weights]
    counts = [int(x) for x in exact]
    # Largest remainder, so the counts add up to exactly EVENTS.
    for i in sorted(range(len(exact)), key=lambda i: exact[i] - counts[i], reverse=True)[
        : EVENTS - sum(counts)
    ]:
        counts[i] += 1
    days: dict[datetime, list[tuple[datetime, int]]] = {}
    for h, c in zip(hours, counts, strict=True):
        days.setdefault(h.replace(hour=0), []).append((h, c))
    return days


GENERATE_SQL = """
INSERT INTO usage_events (tenant_id, occurred_at, received_at, quantity, event_id, metric_id, properties)
SELECT t.tenant_id, g.ts, g.ts + make_interval(secs => random() * 2),
       1 + floor(random() ^ 2 * sm.max_qty)::bigint,
       overlay(overlay(replace(gen_random_uuid()::text, '-', '')
               placing lpad(to_hex((extract(epoch FROM g.ts) * 1000)::bigint), 12, '0') FROM 1 FOR 12)
               placing '7' FROM 13 FOR 1)::uuid,
       sm.metric_id,
       CASE WHEN random() < 0.3 THEN jsonb_build_object(
           'region', (ARRAY['us-east', 'eu-west', 'ap-south'])[1 + floor(random() * 3)::int],
           'plan', (ARRAY['free', 'pro', 'enterprise'])[1 + floor(random() * 3)::int])
       END
FROM (
    SELECT h.hour + make_interval(secs => random() * 3600) AS ts,
           floor(%(tenants)s * random() ^ %(skew)s)::int AS tenant_idx,
           random() AS metric_r
    FROM unnest(%(hours)s::timestamptz[], %(counts)s::int[]) AS h(hour, n),
         generate_series(1, h.n)
    OFFSET 0  -- keep this a separate step so each random() is evaluated once per row
) g
JOIN seed_tenants t ON t.idx = g.tenant_idx
JOIN seed_metrics sm ON sm.tenant_idx = g.tenant_idx
                    AND sm.metric_idx = floor(t.n_metrics * g.metric_r ^ 2)::int
"""


def connect() -> psycopg.Connection:
    conn = psycopg.connect(DATABASE_URL, autocommit=True)
    # Safe here: a crash just means rerunning with --reset. Much faster commits.
    conn.execute("SET synchronous_commit = off")
    return conn


def reset(conn: psycopg.Connection) -> None:
    log("--reset: wiping tenants, keys, metrics, events and rollups")
    conn.execute(
        "TRUNCATE usage_events, usage_hourly, usage_hourly_delta, metrics, api_keys, tenants"
        " RESTART IDENTITY CASCADE"
    )
    conn.execute("DROP TABLE IF EXISTS seed_info")
    # Restore the key if an earlier run died mid-rollup (see main).
    conn.execute(
        "DO $$ BEGIN IF to_regclass('usage_hourly_pkey') IS NULL THEN"
        " ALTER TABLE usage_hourly ADD PRIMARY KEY (tenant_id, metric_id, hour) INCLUDE (quantity, events);"
        " END IF; END $$"
    )


def create_tenants(conn: psycopg.Connection) -> None:
    log(f"creating {TENANTS} tenants, API keys and metrics")
    OUTPUT.mkdir(exist_ok=True)
    rows = []
    with conn.transaction():
        conn.execute("DROP TABLE IF EXISTS seed_tenants, seed_metrics")
        conn.execute("CREATE TABLE seed_tenants (idx int PRIMARY KEY, tenant_id bigint, n_metrics int)")
        conn.execute(
            "CREATE TABLE seed_metrics (tenant_idx int, metric_idx int, metric_id int, max_qty int,"
            " PRIMARY KEY (tenant_idx, metric_idx))"
        )
        for idx in range(TENANTS):
            tenant_id = conn.execute(
                "INSERT INTO tenants (name) VALUES (%s) RETURNING id", (f"tenant-{idx:04d}",)
            ).fetchone()[0]
            key = generate_api_key()
            conn.execute(
                "INSERT INTO api_keys (key_hash, tenant_id) VALUES (%s, %s)",
                (hash_api_key(key), tenant_id),
            )
            n_metrics = 5 + idx % 6
            conn.execute(
                "INSERT INTO seed_tenants VALUES (%s, %s, %s)", (idx, tenant_id, n_metrics)
            )
            for m_idx, (name, max_qty) in enumerate(METRICS[:n_metrics]):
                metric_id = conn.execute(
                    "INSERT INTO metrics (tenant_id, name) VALUES (%s, %s) RETURNING id",
                    (tenant_id, name),
                ).fetchone()[0]
                conn.execute(
                    "INSERT INTO seed_metrics VALUES (%s, %s, %s, %s)",
                    (idx, m_idx, metric_id, max_qty),
                )
            rows.append((tenant_id, idx, key))
    # Rank 0 is the largest tenant. Load tests read this file.
    with open(OUTPUT / "api_keys.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["tenant_id", "size_rank", "api_key"])
        w.writerows(rows)
    log(f"wrote {OUTPUT / 'api_keys.csv'}")


def load_day(day: datetime, hours: list[tuple[datetime, int]]) -> int:
    with connect() as conn:
        cur = conn.execute(
            GENERATE_SQL,
            {
                "tenants": TENANTS,
                "skew": TENANT_SKEW,
                "hours": [h for h, _ in hours],
                "counts": [c for _, c in hours],
            },
        )
        return cur.rowcount


def run_parallel(fn, items) -> list:
    with ThreadPoolExecutor(WORKERS) as pool:
        return list(pool.map(lambda args: fn(*args), items))


def partitions(conn: psycopg.Connection) -> list[str]:
    return [
        r[0]
        for r in conn.execute(
            "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid"
            " WHERE i.inhparent = 'usage_events'::regclass ORDER BY 1"
        )
    ]


def build_index(part: str) -> None:
    with connect() as conn:
        conn.execute("SET maintenance_work_mem = '512MB'")
        conn.execute(f"CREATE INDEX IF NOT EXISTS {part}_tenant_time_idx ON {part} (tenant_id, occurred_at)")
        conn.execute(f"ALTER INDEX {SECONDARY_INDEX} ATTACH PARTITION {part}_tenant_time_idx")


def past_month_partitions(conn: psycopg.Connection) -> list[str]:
    """Partitions whose whole month is over: their rows will never change again."""
    return [
        r[0]
        for r in conn.execute(
            "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid"
            " WHERE i.inhparent = 'usage_events'::regclass"
            "   AND c.relname ~ '^usage_events_\\d{4}_\\d{2}$'"
            "   AND to_date(right(c.relname, 7), 'YYYY_MM')"
            "       < date_trunc('month', now() AT TIME ZONE 'UTC')"
            " ORDER BY 1"
        )
    ]


def cluster(part: str) -> None:
    """Rewrite a closed month in (tenant_id, occurred_at) order.

    Live ingest interleaves all tenants, so one tenant's events for a day are
    spread over thousands of pages, and a page of 100 events costs ~100 random
    reads. Once a month is closed it never changes, so sorting it once puts a
    tenant's events side by side: the same page then costs a few reads.
    In production this is a monthly job with pg_repack (no long lock); here
    plain CLUSTER is fine because nothing else is running. The current month
    is left as live ingest leaves it, so measurements stay honest.
    """
    with connect() as conn:
        conn.execute("SET maintenance_work_mem = '256MB'")
        conn.execute(f"CLUSTER {part} USING {part}_tenant_time_idx")


def vacuum(part: str) -> None:
    with connect() as conn:
        conn.execute(f"VACUUM (FREEZE, ANALYZE) {part}")
        conn.execute(f"ALTER TABLE {part} RESET (autovacuum_enabled)")


def rollup_partition(part: str) -> None:
    # Plain INSERT: the primary key is dropped during this step (see main), so
    # rows append to the heap instead of updating a large index at random
    # positions. Hours never span partitions, so partitions can't collide.
    with connect() as conn:
        conn.execute("SET work_mem = '128MB'")  # millions of groups per month
        conn.execute(
            f"""
            INSERT INTO usage_hourly (tenant_id, metric_id, hour, quantity, events)
            SELECT tenant_id, metric_id, date_trunc('hour', occurred_at, 'UTC'), sum(quantity), count(*)
            FROM {part}
            WHERE tenant_id IN (SELECT tenant_id FROM seed_tenants)
            GROUP BY 1, 2, 3
            """
        )

def main() -> None:
    t0 = time.perf_counter()
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    with connect() as conn:
        if "--reset" in sys.argv:
            reset(conn)
        if conn.execute("SELECT to_regclass('seed_info')").fetchone()[0]:
            sys.exit("Already seeded. Run with --reset to wipe all usage data and seed again.")
        log(f"plan: {EVENTS:,} events, {TENANTS} tenants, {DAYS} days ending {end:%Y-%m-%d %H:00} UTC")

        months_back = (end.year - (end - timedelta(days=DAYS)).year) * 12 + end.month - (
            end - timedelta(days=DAYS)
        ).month
        conn.execute("SELECT ensure_usage_events_partitions(%s, 3)", (months_back,))
        create_tenants(conn)

        parts = partitions(conn)
        conn.execute(f"DROP INDEX IF EXISTS {SECONDARY_INDEX}")
        for part in parts:
            conn.execute(f"ALTER TABLE {part} SET (autovacuum_enabled = false)")

    days = plan_hours(end)
    log(f"generating events: {len(days)} days on {WORKERS} parallel connections")
    t = time.perf_counter()
    done = 0
    with ThreadPoolExecutor(WORKERS) as pool:
        for n in pool.map(lambda item: load_day(*item), days.items()):
            done += n
            if done // 5_000_000 != (done - n) // 5_000_000:
                rate = done / (time.perf_counter() - t)
                log(f"  {done:,} / {EVENTS:,} events ({rate:,.0f}/s)")
    load_s = time.perf_counter() - t
    log(f"generated {done:,} events in {load_s:,.0f}s ({done / load_s:,.0f} events/s)")

    t = time.perf_counter()
    with connect() as conn:
        conn.execute(f"CREATE INDEX {SECONDARY_INDEX} ON ONLY usage_events (tenant_id, occurred_at)")
    run_parallel(build_index, [(p,) for p in parts])
    log(f"built secondary index on {len(parts)} partitions in {time.perf_counter() - t:,.0f}s")

    t = time.perf_counter()
    with connect() as conn:
        closed = past_month_partitions(conn)
    # One at a time: each CLUSTER sorts a whole month in memory and on disk.
    # Six in parallel exhausted a 7.5 GB Docker VM and crashed Postgres.
    for part in closed:
        cluster(part)
    log(f"clustered {len(closed)} closed monthly partitions in {time.perf_counter() - t:,.0f}s")

    t = time.perf_counter()
    # Seeded tenants are new, so their rows can't clash with existing ones.
    # The rollup worker's upserts fail (and retry later, losing nothing) while
    # the key is missing; seeding generates no deltas, so it is idle anyway.
    with connect() as conn:
        conn.execute("ALTER TABLE usage_hourly DROP CONSTRAINT usage_hourly_pkey")
    run_parallel(rollup_partition, [(p,) for p in parts])
    with connect() as conn:
        conn.execute("SET maintenance_work_mem = '1GB'")
        conn.execute(
            "ALTER TABLE usage_hourly ADD PRIMARY KEY (tenant_id, metric_id, hour)"
            " INCLUDE (quantity, events)"  # same as migration 0003
        )
    log(f"computed hourly rollups in {time.perf_counter() - t:,.0f}s")

    t = time.perf_counter()
    run_parallel(vacuum, [(p,) for p in parts])
    with connect() as conn:
        conn.execute("VACUUM ANALYZE usage_hourly, metrics, tenants, api_keys")
    log(f"vacuumed and analyzed in {time.perf_counter() - t:,.0f}s")

    with connect() as conn:
        conn.execute("DROP TABLE seed_tenants, seed_metrics")
        conn.execute(
            "CREATE TABLE seed_info AS SELECT now() AS seeded_at, %s::bigint AS events,"
            " %s::int AS tenants, %s::int AS days",
            (done, TENANTS, DAYS),
        )
        sizes = conn.execute(
            "SELECT pg_size_pretty(sum(pg_table_size(c.oid))),"
            "       pg_size_pretty(sum(pg_indexes_size(c.oid))),"
            "       pg_size_pretty(pg_database_size(current_database()))"
            " FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid"
            " WHERE i.inhparent = 'usage_events'::regclass"
        ).fetchone()
    log(f"usage_events: table {sizes[0]}, indexes {sizes[1]}; database total {sizes[2]}")
    log(f"done in {time.perf_counter() - t0:,.0f}s")


if __name__ == "__main__":
    main()
