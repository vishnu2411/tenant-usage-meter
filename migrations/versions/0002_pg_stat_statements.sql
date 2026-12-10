-- 0002: per-query timing statistics, used to measure and explain performance.
-- The library is preloaded by the Postgres command line in docker-compose.yml.
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
