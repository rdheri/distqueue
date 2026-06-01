-- 0001_init.down.sql
-- Reverses 0001_init.up.sql. Drops in dependency-safe order.
DROP TABLE IF EXISTS job_results;
DROP TABLE IF EXISTS executions;
DROP TABLE IF EXISTS jobs;
DROP TYPE IF EXISTS job_status;
