-- 0003: make usage reads index-only.
--
-- Measured under load on the 50M dataset: a 30-day usage query for a large
-- tenant read ~18,000 buffers, about 5 per row returned. Hourly rows are
-- written in hour order across all tenants, so one tenant's rows are spread
-- over thousands of heap pages, and each row costs a heap visit.
--
-- Carrying quantity and events in the primary key index lets Postgres answer
-- from the index alone (index-only scan), reading a few contiguous index
-- pages per tenant and metric. The cost: rollup updates can no longer be HOT
-- updates, because an indexed column changes. Only the rollup worker writes
-- this table, a few thousand rows per second at most, so that trade is cheap.
ALTER TABLE usage_hourly DROP CONSTRAINT usage_hourly_pkey;
ALTER TABLE usage_hourly ADD PRIMARY KEY (tenant_id, metric_id, hour) INCLUDE (quantity, events);
-- Free space for HOT updates no longer helps; pack pages fully.
ALTER TABLE usage_hourly SET (fillfactor = 100);
