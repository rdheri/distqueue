# DistQueue

**A distributed, fault-tolerant task queue / job scheduler in Go — a from-scratch Sidekiq/Celery/SQS that guarantees every job runs at-least-once with no duplicate side effects, and survives both worker and coordinator (Raft leader) crashes.**

PostgreSQL is the durable source of truth for jobs; `hashicorp/raft` coordinates a 3-replica coordinator cluster (leader election + a tiny replicated operational state); workers scale horizontally and lease jobs over HTTP/JSON. Prometheus + a provisioned Grafana dashboard give full observability.

---

## Architecture at a glance

```
  producers ──HTTP/JSON──▶  ┌───────────────────────────────────────────────┐
                            │           COORDINATORS  (3 replicas)           │
                            │  every node serves the FULL API:               │
                            │    enqueue / lease / ack / nack / stats / dlq   │
                            │                                                 │
                            │   hashicorp/raft  ──elects──▶  ONE leader runs: │
                            │     • visibility-timeout sweeper (requeue)      │
                            │     • stats publisher + backpressure decision   │
                            └───────────────┬─────────────────────────────────┘
                                            │  SQL (pgx): FOR UPDATE SKIP LOCKED,
                                            │             INSERT ON CONFLICT
                                            ▼
                                   ┌──────────────────┐
                                   │    PostgreSQL    │  ← durable source of truth
                                   │  jobs/executions │     (Raft holds NO jobs)
                                   │   /job_results   │
                                   └────────▲─────────┘
                                            │ lease/ack/nack (long-poll, failover)
            ┌───────────────────────────────┼───────────────────────────────┐
            │                       WORKERS (N, scalable)                    │
            │  long-poll lease ▸ run idempotent handler ▸ ack/nack ▸ repeat  │
            │  bounded concurrency • graceful drain • /metrics endpoint      │
            └─────────────────────────────────────────────────────────────────┘

  coordinators + workers expose /metrics ──▶ Prometheus ──▶ provisioned Grafana
```

Full component-by-component detail and the complete job lifecycle are in
[`ARCHITECTURE.md`](./ARCHITECTURE.md).

---

## Failure Guarantees

DistQueue makes the following guarantees explicit and testable (see the chaos
test in §(d)):

- **At-least-once delivery.** Once `POST /api/v1/jobs` returns 2xx, the job is
  durably in Postgres and *will* run. A worker that crashes mid-job loses its
  lease; the leader's sweeper requeues the job; another worker runs it.
- **No duplicate side effects.** Delivery is at-least-once, so a job *body* may
  run more than once. Effects are made exactly-once by **idempotency keys**:
  the demo handler writes results `ON CONFLICT (idempotency_key) DO NOTHING`, so
  a re-delivered job's effect lands exactly once. The chaos test proves this:
  `executions` (one row per body run) may exceed N, while `job_results`
  (keyed effect) equals N exactly.
- **Survives worker death.** A killed worker's in-flight jobs are auto-requeued
  after the **visibility timeout** expires.
- **Survives coordinator / Raft-leader death.** Killing the leader mid-execution
  triggers a Raft re-election among the survivors; the API stays available on
  all nodes throughout (no client failover needed), and the sweeper resumes on
  the new leader. Because **jobs live in Postgres, not in Raft**, even wiping the
  entire Raft cluster loses zero jobs.
- **Poison jobs are quarantined.** Each delivery costs an attempt; after
  `max_attempts` the job is moved to the **dead-letter queue** with exponential
  backoff between attempts, so one bad job never blocks the queue.
- **Backpressure under overload.** When pending depth exceeds the configured
  threshold, enqueue returns **HTTP 429 + `Retry-After`** *before* doing any DB
  work, shedding load early to protect Postgres.
- **Graceful shutdown.** On SIGTERM, workers drain in-flight jobs and ack them;
  coordinators transfer Raft leadership and finish in-flight requests before
  exiting.

---

## Prerequisites

- **Docker** + **docker compose** (v2; the legacy `docker-compose` v1 also works
  — scripts auto-detect).
- For local (non-Docker) runs: **Go 1.22+** and a reachable **PostgreSQL**.
- For the chaos test / demo: **bash**, **curl**, **jq**.

> **Note on `go.sum`:** dependencies are pinned in `go.mod` but `go.sum` is not
> committed. Run `go mod tidy` once (or just build via Docker, which does it for
> you) to resolve and lock the dependency tree on first use.

---

## (a) Run locally

This runs **one coordinator + one worker** directly on your machine against a
local Postgres. (For the full 3-coordinator HA cluster, use docker-compose in
§(b).)

```bash
# 0. Resolve dependencies once (writes go.sum). Needs network.
go mod tidy

# 1. Start a Postgres for the queue (or point LOCAL_DSN at your own).
make up-postgres
#   ≡ docker compose up -d postgres

# 2. In one terminal: a single, self-bootstrapping coordinator on :8080.
make run-coordinator

# 3. In another terminal: a worker that consumes the "default" queue.
make run-worker

# 4. Submit a job and watch it run.
curl -s -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"hello-1","queue":"default","payload":{"msg":"hi"}}' | jq .

# 5. Inspect.
curl -s http://localhost:8080/api/v1/stats   | jq .   # live + replicated depths
curl -s http://localhost:8080/api/v1/cluster | jq .   # raft leadership
curl -s http://localhost:8080/api/v1/jobs/<id> | jq . # single job status
```

The raw env-var contract for both binaries (used by the Makefile targets above)
is documented inline in `internal/config/config.go`. The key ones:
`NODE_ID, HTTP_ADDR, RAFT_ADDR, RAFT_DIR, RAFT_BOOTSTRAP, RAFT_PEERS, POSTGRES_DSN`
(coordinator) and `WORKER_ID, COORDINATORS, QUEUE, CONCURRENCY, VISIBILITY_TIMEOUT,
METRICS_ADDR, POSTGRES_DSN, JOB_SLEEP` (worker).

---

## (b) Run the full docker-compose cluster

One command brings up **3 coordinators + 4 workers + Postgres + Prometheus +
Grafana**, fully wired:

```bash
make up
#   ≡ docker compose up --build -d --scale worker=4
```

| Service | URL |
|---|---|
| Coordinator 1 / 2 / 3 (full API each) | http://localhost:8080 / :8081 / :8082 |
| Prometheus | http://localhost:9090 |
| Grafana (anonymous, the **DistQueue** dashboard) | http://localhost:3000 |
| Postgres | `localhost:5432` (`distqueue`/`distqueue`) |

Scale workers up or down at any time:

```bash
docker compose up -d --scale worker=8     # Prometheus DNS-SD picks them up automatically
```

Tear everything down (including volumes / all state):

```bash
make down
#   ≡ docker compose down -v
```

---

## (c) Run the tests

```bash
# Unit tests — no external dependencies (backoff math, FSM apply/snapshot,
# config parsing).
make test
#   ≡ go test ./... -count=1

# Integration tests — exercise the real SQL correctness paths (idempotent
# enqueue, SKIP LOCKED leasing, fenced ack/nack, retry→dead-letter, and the
# visibility-timeout sweep). Needs Postgres up.
make up-postgres
make test-integration
#   ≡ DISTQUEUE_TEST_DSN="postgres://distqueue:distqueue@localhost:5432/distqueue?sslmode=disable" \
#       go test ./internal/store/ -run Integration -v -count=1
```

---

## (d) Run the chaos test

The headline correctness proof. It submits a known set of jobs (including
deliberately flaky ones), then **kills workers *and* the Raft leader
mid-execution**, lets the cluster recover, and asserts via SQL that **every job
ran exactly once — no loss, no duplicate side effect.**

```bash
make chaos
#   ≡ ./scripts/chaos_test.sh
```

What it asserts after the dust settles (parameters overridable via env, defaults
`N=300 WORKERS=4 DRAIN_TIMEOUT=180`):

- `job_results == N` → **no loss and no duplicate effects** (keyed, `ON CONFLICT`).
- `executions >= N` → **redelivery actually happened** (proves at-least-once was
  exercised, not just got lucky).
- `succeeded == N`, `pending == 0`, `leased == 0`, `dead == 0`, duplicate keys `== 0`.

It exits non-zero with a diff table if any invariant is violated.

---

## (e) Run the benchmark

Against a running cluster (start it with `make up` first):

```bash
make bench
#   ≡ go run ./cmd/bench -coord http://localhost:8080

# Tune the load:
go run ./cmd/bench -coord http://localhost:8080 -n 5000 -c 100 -probes 300
```

The benchmark reports **submit throughput**, **end-to-end drain throughput
(jobs/sec)**, and **latency percentiles (p50 / p95 / p99)** measured by probe
jobs submitted-to-completion. Flags: `-n` jobs, `-c` concurrent submitters,
`-queue`, `-probes`, `-timeout`.

### Benchmark numbers

Measured on `[MEASURE: hardware, e.g. M2 Pro / 8 vCPU cloud VM]` with
`[MEASURE: N jobs, C submitters, W workers, CONCURRENCY]`, JOB_SLEEP=`[MEASURE]`:

| Metric | Value |
|---|---|
| Submit throughput | `[MEASURE]` submits/sec |
| End-to-end throughput | `[MEASURE]` jobs/sec |
| Latency p50 | `[MEASURE]` ms |
| Latency p95 | `[MEASURE]` ms |
| Latency p99 | `[MEASURE]` ms |

> Throughput scales with worker count until Postgres connection/IO becomes the
> bound; the dominant per-job cost is the `JOB_SLEEP` in the demo handler, which
> simulates real work — set it to `0` to measure raw queue overhead.

### Demo

A scripted, narrated walkthrough (submit jobs → kill a worker → watch the
visibility timeout requeue → kill the Raft leader → poison job → DLQ) is in
`scripts/demo.sh`. Record it with asciinema:

```bash
asciinema rec -c './scripts/demo.sh' distqueue-demo.cast
```

Demo recording: `[DEMO LINK PLACEHOLDER — e.g. https://asciinema.org/a/XXXXXX]`

---

## HTTP API reference

| Method & path | Purpose |
|---|---|
| `POST /api/v1/jobs` | Submit a job. Body: `{idempotency_key?, queue, payload, max_attempts?, priority?}`. `201` created, `200` deduped, `429` backpressured. |
| `GET /api/v1/jobs/{id}` | Fetch one job by id. |
| `GET /api/v1/jobs?idempotency_key=...` | Look up a job by idempotency key. |
| `POST /api/v1/lease` | Worker leases up to N jobs. Body: `{queue, worker_id, max_jobs, visibility_timeout_seconds}`. |
| `POST /api/v1/ack` | Mark a leased job succeeded (fenced by `worker_id`). |
| `POST /api/v1/nack` | Mark a leased job failed → retry-with-backoff or dead-letter. |
| `GET /api/v1/stats` | `{live, replicated, requeued_lifetime}` queue depths. |
| `GET /api/v1/dlq` | List dead-lettered jobs. |
| `POST /api/v1/dlq/{id}/requeue` | Requeue a dead-lettered job. |
| `GET /api/v1/cluster` | Raft view: `{is_leader, leader_address, members, raft}`. |
| `GET /healthz`, `GET /readyz` | Liveness / readiness. |
| `GET /metrics` | Prometheus metrics. |

---

## Observability

Both services export Prometheus metrics (names prefixed `distqueue_`): jobs
submitted/deduped/leased/completed/retried/deadlettered, visibility timeouts,
backpressure rejections, a job-duration histogram, queue depth by state, the
Raft leader gauge, and per-worker processed/in-flight gauges. The provisioned
Grafana dashboard (**DistQueue**, uid `distqueue-main`) charts queue depth,
throughput (jobs/sec), p50/p95/p99 latency, retry count, DLQ size, backpressure
rejections, and Raft leader count — across all coordinators and scaled workers.

---

## Design Decisions & Tradeoffs

### Why at-least-once, not exactly-once?
True exactly-once *delivery* across process and network failures is impossible
in the general case (the two-generals problem): a worker can finish a job and die
before its ack is recorded, and the coordinator cannot distinguish "done but
unacked" from "never ran." Rather than pretend otherwise, DistQueue guarantees
**at-least-once delivery** and pushes the duplicate-suppression to where it can
actually be solved: the **effect**. We deliver possibly-more-than-once and make
the *side effect* idempotent. This is the same choice SQS, Sidekiq, and Celery
make, and it's the honest one.

### Why idempotency keys?
They do double duty. (1) **Producer dedup:** the key is a `UNIQUE` column, so a
producer that retries a submit (because it didn't see our response) cannot create
two jobs — the second insert is a no-op. (2) **Exactly-once effect:** the handler
keys its result write on the idempotency key (`ON CONFLICT DO NOTHING`), so a
job redelivered after a crash applies its effect exactly once. The key is the
single thread that ties producer intent → durable job → idempotent effect.

### What a visibility timeout buys us
When a worker leases a job we set `lease_expires_at = now() + timeout` and mark it
`leased` (invisible to other workers). If the worker acks, done. If the worker
*crashes*, it never acks; once `lease_expires_at` passes, the leader's sweeper
flips the job back to `pending` and another worker picks it up. This is how we get
automatic recovery from worker death **without any heartbeating or failure
detector** — the absence of an ack within the timeout *is* the failure signal.
The tradeoff is latency vs. false-requeue: too short and a slow-but-alive worker's
job gets double-run (safe, thanks to idempotency, but wasteful); too long and
recovery from a real crash is delayed. Default 30s; tune per workload via
`VISIBILITY_TIMEOUT`. Crucially, **attempts are charged at lease time**, so a job
that crashes its worker every run still exhausts `max_attempts` and dead-letters
instead of looping forever.

### How Raft leader election + log replication work here
We use `hashicorp/raft` (not a hand-rolled implementation). The three coordinators
form a Raft cluster; Raft elects exactly one **leader** and re-elects a new one
from the survivors if the leader dies, as long as a **majority (2 of 3)** is alive.
We use this for one thing: ensuring the **singleton background loops** (the
visibility-timeout sweeper and the stats publisher) run on exactly one node at a
time, and automatically migrate to a survivor on leader death. The replicated log
/ FSM carries only **small operational state** — recent queue stats, a lifetime
requeue counter, and the backpressure threshold — *never jobs*. The big tradeoff,
and the most important design decision in the project: **jobs are durable in
Postgres, not in the Raft log.** That keeps the Raft FSM tiny and fast, sidesteps
the need to replicate large/high-churn job state through consensus, and means the
blast radius of losing Raft entirely is a few seconds of cached stats — not a
single job. The cost is that we depend on Postgres for durability (a single
logical DB is the correctness anchor); in production you'd run Postgres
replicated/HA, which is a well-trodden path.

### Why all three coordinators serve the full API
Enqueue/lease/ack/nack are just Postgres operations guarded by `UNIQUE` and
`SKIP LOCKED`; they need no coordination, so every node can serve them. This makes
the API horizontally scalable and means **leader death doesn't interrupt request
serving at all** — clients keep using whichever coordinator they're pointed at,
and workers already failover across the coordinator list. Only the maintenance
loops are leader-gated.

### Backpressure strategy
The leader's stats loop publishes the current pending depth; each coordinator
caches it atomically and compares against a replicated threshold from the FSM. On
enqueue we check this **before** touching the database and return **429 +
`Retry-After`** when over the line. We shed load at the cheapest possible point
(no DB round-trip for rejected work), and the threshold is configurable
(`BACKPRESSURE_MAX_DEPTH`) and reconfigurable at runtime through Raft. The
tradeoff is that the cached depth lags reality by up to one stats interval, so the
limit is soft, not exact — acceptable for protecting the datastore, and far
cheaper than a synchronous count on every enqueue.

### Why `SELECT ... FOR UPDATE SKIP LOCKED` for dequeue
It gives race-free concurrent leasing with no application-level locks and no
single dequeue bottleneck: N workers issue the lease query concurrently and each
walks past rows already locked by another transaction, grabbing a disjoint batch.
It's the standard, battle-tested Postgres-as-a-queue primitive, and it keeps the
coordinator stateless w.r.t. which worker is getting which job.

---

## Project layout

```
cmd/coordinator   coordinator entrypoint (API + Raft + leader loops)
cmd/worker        worker entrypoint (lease loop + handler + metrics)
cmd/bench         load generator (throughput + p50/p95/p99)
internal/api      HTTP/JSON handlers + routing
internal/coordinator  sweeper, stats publisher, backoff, backpressure
internal/raftnode     hashicorp/raft node + tiny FSM
internal/store        pgx layer, SQL correctness, embedded migrations
internal/worker       lease client (failover) + worker runtime + demo handler
internal/model        shared types (Job, requests, commands)
internal/metrics      Prometheus metric definitions
internal/config       env-driven configuration
deploy/               Prometheus config + Grafana provisioning & dashboard
scripts/              chaos_test.sh, demo.sh
```

## License

[MIT](./LICENSE).
