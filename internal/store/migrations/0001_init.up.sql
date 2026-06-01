-- 0001_init.up.sql
-- Core schema for DistQueue. Postgres is the durable source of truth for all
-- jobs. The design leans hard on two Postgres primitives:
--   1) a UNIQUE constraint on idempotency_key  -> producer-side dedup
--   2) SELECT ... FOR UPDATE SKIP LOCKED        -> safe concurrent dequeue
-- Neither requires Raft; Raft only coordinates the singleton control loops.

-- Job lifecycle states. An ENUM (vs free text) gives us cheap storage and a
-- DB-level guard against typos writing impossible states.
DO $$ BEGIN
    CREATE TYPE job_status AS ENUM ('pending', 'leased', 'succeeded', 'failed', 'dead');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS jobs (
    id               BIGSERIAL PRIMARY KEY,
    -- The dedup token. UNIQUE is what makes "submit the same job twice" a
    -- no-op instead of two jobs. Producers that retry a submit (timeout,
    -- network blip) reuse the key and get the original job back.
    idempotency_key  TEXT        NOT NULL UNIQUE,
    queue            TEXT        NOT NULL DEFAULT 'default',
    payload          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    status           job_status  NOT NULL DEFAULT 'pending',
    -- attempts is incremented at LEASE time, not at completion. This means a
    -- worker that crashes mid-job still "spends" an attempt, which is what we
    -- want: a poison job that reliably crashes workers must eventually be
    -- dead-lettered rather than retried forever.
    attempts         INT         NOT NULL DEFAULT 0,
    max_attempts     INT         NOT NULL DEFAULT 5,
    priority         INT         NOT NULL DEFAULT 0,
    -- visible_at implements both initial scheduling and retry backoff: a job is
    -- only leasable when visible_at <= now(). A backoff is just "push
    -- visible_at into the future." No separate scheduler table needed.
    visible_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- The visibility-timeout deadline while leased. The sweeper reclaims rows
    -- whose lease_expires_at < now().
    lease_expires_at TIMESTAMPTZ,
    -- Which worker holds the lease. Used as a fencing token on ack/nack so a
    -- zombie worker whose lease was already reclaimed cannot corrupt state.
    locked_by        TEXT,
    last_error       TEXT,
    result           JSONB,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Dispatch index: the hot path is "find the next pending, eligible job for this
-- queue, highest priority first, oldest first." A partial index on status =
-- 'pending' keeps the index tiny (it excludes the millions of succeeded rows)
-- and makes the FOR UPDATE SKIP LOCKED dequeue an index scan.
CREATE INDEX IF NOT EXISTS idx_jobs_dispatch
    ON jobs (queue, priority DESC, visible_at ASC)
    WHERE status = 'pending';

-- Sweep index: the sweeper scans only leased rows whose lease expired.
CREATE INDEX IF NOT EXISTS idx_jobs_lease
    ON jobs (lease_expires_at)
    WHERE status = 'leased';

-- Lookup index for "find job by idempotency key" status queries.
CREATE INDEX IF NOT EXISTS idx_jobs_idem ON jobs (idempotency_key);

-- ---------------------------------------------------------------------------
-- Demo workload tables. These model an application "side effect" so the chaos
-- test can PROVE the at-least-once + idempotency guarantee:
--
--   * executions   : append-only. One row EVERY time a worker runs the job
--                    body. Under faults this can have >1 row per key, proving
--                    redelivery actually happened.
--   * job_results  : keyed by idempotency_key (PRIMARY KEY). The worker writes
--                    here with ON CONFLICT DO NOTHING, so the *side effect*
--                    happens at most once even if the body runs twice.
--
-- After chaos: count(job_results) == N submitted  => no loss, no duplicates.
--              count(executions)  >= N             => redelivery occurred.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS executions (
    id              BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT        NOT NULL,
    job_id          BIGINT      NOT NULL,
    worker_id       TEXT        NOT NULL,
    executed_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS job_results (
    idempotency_key TEXT        PRIMARY KEY,
    job_id          BIGINT      NOT NULL,
    worker_id       TEXT        NOT NULL,
    output          JSONB,
    executed_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
