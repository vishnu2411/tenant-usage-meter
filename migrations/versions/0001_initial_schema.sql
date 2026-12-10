-- 0001: initial data model. Reasoning for each choice is in docs/DESIGN.md, section 4.

-- Tenants -------------------------------------------------------------------

CREATE TABLE tenants (
    id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       text        NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- API keys are stored as SHA-256 hashes, never in plain text. Keys are long
-- random strings, so a fast hash is enough; the hash itself is the lookup key.
CREATE TABLE api_keys (
    key_hash   bytea       PRIMARY KEY CHECK (length(key_hash) = 32),
    tenant_id  bigint      NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);

CREATE INDEX api_keys_tenant_id_idx ON api_keys (tenant_id);

-- Metric names are scoped per tenant and stored once here; events carry the
-- 4-byte id instead of repeating the name on every row.
CREATE TABLE metrics (
    id         integer     GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id  bigint      NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    name       text        NOT NULL CHECK (name ~ '^[a-z][a-z0-9_.]{0,62}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, name)
);

-- Raw events ----------------------------------------------------------------

-- Columns are ordered widest first to avoid alignment padding.
-- No foreign keys: an FK check per inserted row is too costly on the hot
-- path, and tenant_id always comes from a verified API key.
CREATE TABLE usage_events (
    tenant_id   bigint      NOT NULL,
    occurred_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    quantity    bigint      NOT NULL CHECK (quantity >= 0),
    event_id    uuid        NOT NULL,
    metric_id   integer     NOT NULL,
    properties  jsonb,
    -- Idempotency key. Postgres requires the partition key in every unique
    -- constraint on a partitioned table, so occurred_at is part of it.
    PRIMARY KEY (tenant_id, event_id, occurred_at)
) PARTITION BY RANGE (occurred_at);

-- Serves GET /v1/events: one tenant, a time range, in time order.
-- Defined on the parent so every partition gets it automatically.
CREATE INDEX usage_events_tenant_time_idx ON usage_events (tenant_id, occurred_at);

-- Safety net so an insert never fails for lack of a partition. It should
-- stay empty: the API rejects timestamps outside the accepted window, and
-- partitions are created ahead of time.
CREATE TABLE usage_events_default PARTITION OF usage_events DEFAULT;

-- Creates the monthly partition containing p_month, if it does not exist.
-- Month boundaries are UTC midnights, whatever the session's time zone.
CREATE FUNCTION create_usage_events_partition(p_month date)
RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    v_month date        := date_trunc('month', p_month)::date;
    v_start timestamptz := v_month::timestamp AT TIME ZONE 'UTC';
    v_end   timestamptz := (v_month + interval '1 month')::timestamp AT TIME ZONE 'UTC';
    v_name  text        := format('usage_events_%s', to_char(v_month, 'YYYY_MM'));
BEGIN
    IF to_regclass(v_name) IS NULL THEN
        EXECUTE format(
            'CREATE TABLE %I PARTITION OF usage_events FOR VALUES FROM (%L) TO (%L)',
            v_name, v_start, v_end
        );
    END IF;
    RETURN v_name;
END;
$$;

-- Ensures partitions exist from p_months_back months before the current UTC
-- month to p_months_ahead months after it. Safe to call repeatedly.
CREATE FUNCTION ensure_usage_events_partitions(p_months_back int, p_months_ahead int)
RETURNS SETOF text
LANGUAGE sql AS $$
    SELECT create_usage_events_partition(
        (date_trunc('month', now() AT TIME ZONE 'UTC') + make_interval(months => m))::date
    )
    FROM generate_series(-p_months_back, p_months_ahead) AS m;
$$;

-- Six months of history (the seed range) and three months ahead.
SELECT ensure_usage_events_partitions(6, 3);

-- Aggregates ----------------------------------------------------------------

-- Append-only, pre-aggregated per request. Writers only ever INSERT here, so
-- concurrent writers for the same tenant never wait on each other's locks.
-- The rollup worker drains it into usage_hourly every second.
-- No primary key or index: the worker reads and deletes the whole table,
-- and it stays small (seconds' worth of rows).
CREATE TABLE usage_hourly_delta (
    tenant_id bigint      NOT NULL,
    hour      timestamptz NOT NULL,
    quantity  bigint      NOT NULL,
    events    bigint      NOT NULL,
    metric_id integer     NOT NULL
) WITH (
    -- The table is emptied every second, so vacuum it often to keep it small.
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold    = 10000,
    autovacuum_vacuum_cost_delay   = 0
);

-- Totals per tenant, metric and UTC hour. Only the rollup worker writes here.
CREATE TABLE usage_hourly (
    tenant_id bigint      NOT NULL,
    hour      timestamptz NOT NULL,
    quantity  bigint      NOT NULL,
    events    bigint      NOT NULL,
    metric_id integer     NOT NULL,
    PRIMARY KEY (tenant_id, metric_id, hour)
) WITH (
    -- Leave free space on each page so that updates to the current hour can
    -- be HOT updates (no index change, no new index entry).
    fillfactor = 80
);
