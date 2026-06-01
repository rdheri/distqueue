# DistQueue — Architecture

This document explains every component of DistQueue and traces the full lifecycle
of a job from submission to completion (or dead-lettering). It is the companion to
`README.md`, which covers running, benchmarking, and the high-level design
rationale.

---

## 1. The one big idea

> **PostgreSQL is the durable source of truth for jobs. Raft is a coordination
> layer only — it elects a single leader to run background loops. It does *not*
> store jobs.**

Almost every design decision falls out of that split. If you internalize one
thing, internalize this: **wiping the entire Raft cluster loses zero jobs**,
because jobs live in Postgres. Raft only decides *which coordinator* is allowed
to run the singleton maintenance loops (the visibility-timeout sweeper and the
stats publisher) at any given moment.

This is deliberately *not* the textbook "replicate the queue through the Raft
log" design. See `README.md` → "Design Decisions & Tradeoffs" for why we don't
put jobs in the Raft FSM.

---

## 2. Component map

```
                                   ┌──────────────────────────────────────────┐
   producers / clients             │              COORDINATOR (x3)             │
   (HTTP/JSON)                     │                                            │
        │                          │  ┌─────────────┐      ┌──────────────────┐│
        │  POST /api/v1/jobs       │  │  HTTP API    │      │  Raft node       ││
        │  POST /api/v1/lease ─────┼─▶│  (all nodes  │      │  (hashicorp/raft)││
        │  POST /api/v1/ack/nack   │  │   serve it)  │      │  - leader elect  ││
        │  GET  /api/v1/stats      │  └──────┬──────┘       │  - tiny FSM:     ││
        │                          │         │              │    stats+config  ││
        │                          │         │              └─────────┬────────┘│
        │                          │         ▼                        │         │
        │                          │  ┌──────────────┐    leader-only │         │
        │                          │  │ store (pgx)  │  ┌─────────────▼───────┐ │
        │                          │  │ SQL layer    │  │ sweeper loop        │ │
        │                          │  └──────┬───────┘  │ stats publisher     │ │
        │                          │         │          └─────────────────────┘ │
        └──────────────────────────┴─────────┼────────────────────────────────┘
                                              │
                                   ┌──────────▼───────────┐
                                   │      PostgreSQL       │  durable job state
                                   │  jobs / executions /  │  (the source of truth)
                                   │     job_results       │
                                   └──────────▲───────────┘
                                              │ lease/ack/nack over HTTP
                ┌─────────────────────────────┼─────────────────────────────┐
                │            WORKERS (xN, horizontally scalable)             │
                │  long-poll lease ▸ run handler ▸ ack/nack ▸ repeat         │
                │  bounded concurrency, graceful drain, own metrics endpoint │
                └────────────────────────────────────────────────────────────┘

   observability:  coordinators + workers expose /metrics  ──▶ Prometheus ──▶ Grafana
```

### 2.1 Coordinator (`cmd/coordinator`, `internal/coordinator`, `internal/api`, `internal/raftnode`)

Three replicas run in the cluster. Each coordinator:

- **Serves the full HTTP/JSON API.** Enqueue, lease, ack, nack, stats, DLQ, and
  cluster introspection all route straight to Postgres and work on *any* of the
  three nodes. This is what lets the API horizontally scale and survive the
  leader dying without any client-side routing changes — a client can hit
  `coord1`, `coord2`, or `coord3` interchangeably.
- **Participates in Raft** via `internal/raftnode`. Exactly one node is the
  leader at a time. The leader, and only the leader, runs:
  - the **visibility-timeout sweeper** (`SweepExpiredLeases`), which reclaims
    jobs whose worker leased them but never acked (crashed worker).
  - the **stats publisher**, which reads live depths from Postgres and applies
    them to the Raft FSM so all replicas share a recent view + a backpressure
    decision.
- **Owns the schema.** On boot each coordinator runs migrations idempotently
  (`schema_migrations` guard, one transaction per migration), so the first one
  up creates the tables and the rest no-op.

Why are background loops leader-only? Because running the sweeper on all three
nodes simultaneously would be redundant work and contention. Raft gives us a
*single* elected owner that automatically moves to a survivor if the current
owner dies — exactly the primitive a singleton background job needs.

### 2.2 Raft node (`internal/raftnode`)

Wraps `hashicorp/raft` with a BoltDB log/stable store and a file snapshot store.

- **FSM (`fsm.go`)** is intentionally tiny. It holds: the most recent queue
  `Stats` (pending/leased/dead), a lifetime `requeued` counter, and the
  backpressure threshold + enabled flag. Commands: `CmdUpdateStats`,
  `CmdRecordSweep`, `CmdSetBackpressure`. It is JSON-snapshotted. **No jobs ever
  enter this FSM** — losing it costs at most a few seconds of cached stats, never
  a job.
- **Leadership transport** advertises the *configured DNS host:port* verbatim
  (a custom `staticAddr`), not the resolved container IP. This matters in Docker:
  container IPs change across restarts, but the Raft peer set is persisted; if we
  advertised the IP, a restarted leader would rejoin under a stale address and
  the cluster could wedge. Advertising `coord2:9080` keeps the persisted config
  stable across restarts.
- **Backpressure threshold** is seeded directly into the FSM at construction on
  every replica (identical config in compose), so it is correct from the first
  millisecond without waiting for a Raft apply. `CmdSetBackpressure` is reserved
  for runtime reconfiguration.

### 2.3 Store / SQL layer (`internal/store`)

A `pgxpool`-backed data layer. This is where correctness actually lives. Two
Postgres primitives do the heavy lifting:

1. **`UNIQUE` constraint on `idempotency_key`** → producer-side dedup. `Enqueue`
   is `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING` and reports whether a
   row was created. A producer that retries a submit can't create two jobs.
2. **`SELECT ... FOR UPDATE SKIP LOCKED`** → race-free concurrent dequeue. Many
   workers call `Lease` at once; `SKIP LOCKED` lets each grab a disjoint set of
   rows with no coordinator-side locking and no double-leasing.

Key methods: `Enqueue`, `Lease`, `Ack`, `Nack`, `SweepExpiredLeases`,
`GetByID`, `GetByIdempotencyKey`, `Stats`, `PendingDepth`, `ListDead`,
`RequeueDead`.

### 2.4 Worker (`cmd/worker`, `internal/worker`)

Workers are deliberately thin and stateless w.r.t. the queue. Each worker:

- Long-polls **`/api/v1/lease`** against the list of coordinators with automatic
  **failover** (if `coord1` is down it tries `coord2`, etc.). This is the
  SQS `ReceiveMessage` model.
- Runs the job through a **`Handler`** with **bounded concurrency** (a
  semaphore), then **acks** on success or **nacks** on failure.
- On shutdown, **drains** in-flight jobs (its own context stays alive long
  enough to finish/ack them) before exiting.

The bundled `DemoHandler` is what makes the chaos test verifiable: it has its own
Postgres pool and writes to two audit tables (see §4). In a real deployment you'd
replace `DemoHandler` with your business logic; the only contract is that the
handler be **idempotent** keyed on the job's idempotency key.

### 2.5 Observability (`internal/metrics`, `deploy/`)

Both services expose Prometheus metrics on `/metrics`. Prometheus scrapes the
three coordinators (static targets) and all workers (Docker DNS service
discovery, so `--scale worker=N` is picked up automatically). Grafana is
provisioned with the Prometheus datasource and a dashboard (queue depth,
throughput, p50/p95/p99 latency, retries, DLQ size, backpressure, Raft leader
count) — no manual clicking required.

---

## 3. Data model

Three tables (`internal/store/migrations/0001_init.up.sql`):

### `jobs` — the queue itself
| column | purpose |
|---|---|
| `id` (uuid) | primary key |
| `idempotency_key` (text, **UNIQUE**) | producer dedup; also the audit join key |
| `queue` (text) | logical queue name (workers consume one queue) |
| `payload` (jsonb) | opaque job body |
| `status` (enum) | `pending` / `leased` / `succeeded` / `failed` / `dead` |
| `attempts` (int) | incremented at **lease** time (see §4) |
| `max_attempts` (int) | default 5; exceeding it dead-letters the job |
| `priority` (int) | higher leased first |
| `visible_at` (timestamptz) | job is eligible only when `visible_at <= now()` (backoff & scheduling) |
| `lease_expires_at` (timestamptz) | when an in-flight lease is considered abandoned |
| `locked_by` (text) | worker id holding the lease (lease fencing) |
| `last_error`, `result` | diagnostics / output |
| `created_at`, `updated_at` | timestamps |

Partial indexes make the hot dequeue query (`status='pending' AND visible_at<=now()`
ordered by priority) and the sweep query (`status='leased' AND lease_expires_at<now()`)
cheap.

### `executions` — append-only redelivery audit
One row **every time a job body actually runs**. `count >= N` proves at-least-once
redelivery happened (and lets the chaos test see retries).

### `job_results` — exactly-once *effect* audit
Primary key on `idempotency_key`, written `ON CONFLICT DO NOTHING`. `count == N`
proves **no loss and no duplicate side effect**: even if a body runs twice
(redelivery), the keyed effect lands exactly once.

The pair (`executions` may exceed N, `job_results` must equal N) is precisely the
distinction between *at-least-once delivery* and *exactly-once effect*.

---

## 4. Job lifecycle

```
 submit
   │  POST /api/v1/jobs  (idempotency_key, queue, payload, max_attempts, priority)
   │  └─ backpressure check FIRST (HTTP 429 + Retry-After if overloaded)
   ▼
 [pending]  INSERT ON CONFLICT DO NOTHING        (dup key → 200 deduped, no new row)
   │
   │  worker long-polls POST /api/v1/lease
   │  └─ SELECT ... FOR UPDATE SKIP LOCKED
   │     attempts += 1                ◀── attempts charged at LEASE, not completion
   │     lease_expires_at = now() + visibility_timeout
   │     locked_by = worker_id
   ▼
 [leased]   worker runs Handler
   │           └─ INSERT executions (always)            ── redelivery audit
   │           └─ INSERT job_results ON CONFLICT NOTHING ── exactly-once effect
   │
   ├─ success → POST /api/v1/ack  (fenced: WHERE status='leased' AND locked_by=$w)
   │              ▼
   │            [succeeded]
   │
   ├─ failure → POST /api/v1/nack (fenced)
   │              ├─ attempts >= max_attempts → [dead]   (dead-letter queue)
   │              └─ else → [pending], visible_at = now() + backoff(attempts)
   │                                            (capped exponential + full jitter)
   │
   └─ worker CRASH (no ack/nack)
                │  lease_expires_at passes
                │  leader's sweeper: SweepExpiredLeases()
                ▼
              [pending]  (visible again, re-leasable; attempt already charged)
```

### Why `attempts` is charged at lease time
If we incremented attempts only on explicit failure, a job that crashes the
worker every time it runs (a "poison" job that segfaults the process before it
can nack) would be retried forever — it would never accumulate attempts. By
charging the attempt at lease time, **every delivery costs an attempt**, so even
jobs that kill their worker eventually exhaust `max_attempts` and get
dead-lettered instead of poisoning the queue indefinitely.

### Lease fencing
`ack`/`nack` carry `WHERE status='leased' AND locked_by=$workerID`. Consider a
worker that is slow, has its lease swept and reassigned, then "wakes up" and
tries to ack. Its `locked_by` no longer matches (a newer worker owns the lease),
so the update affects zero rows and the API returns **HTTP 409 / lease-lost**.
A zombie worker therefore cannot corrupt a job another worker now owns.

### Backoff
`coordinator.Backoff(attempt)` is capped exponential with **full jitter** (the
AWS "exponential backoff and jitter" recipe): base 500 ms, cap 5 min. Jitter
spreads retries so a burst of simultaneous failures doesn't re-stampede in
lockstep. The backoff is realized by pushing `visible_at` into the future; the
job simply isn't eligible to lease until then.

---

## 5. Failure scenarios (how the pieces combine)

| Failure | What happens | Job safety |
|---|---|---|
| Worker crashes mid-job | lease expires → leader's sweeper requeues it | re-run; effect still once via `job_results` |
| Worker double-runs after stale lease | ack/nack fenced by `locked_by` → 409 | no corruption; effect already idempotent |
| Producer retries submit | `ON CONFLICT DO NOTHING` | no duplicate job |
| Raft leader dies | survivors elect a new leader; API stays up on all nodes | sweeper resumes on new leader; nothing lost |
| Entire Raft cluster wiped | jobs untouched in Postgres; new cluster re-elects | zero job loss (Raft holds no jobs) |
| Poison job | attempt charged each lease → exhausts `max_attempts` → `dead` | quarantined in DLQ, queue keeps flowing |
| Overload | enqueue returns 429 + Retry-After before touching the DB | shed load early, protect Postgres |
| Graceful shutdown | workers drain in-flight & ack; coordinators transfer leadership then stop | no abrupt lease loss |

---

## 6. Process startup & shutdown

**Coordinator boot:** load config → connect Postgres (retry) → run migrations
(idempotent) → start Raft node (bootstrap only if configured and no existing
state) → start leader-only loops in a cancelable goroutine → serve HTTP.

**Coordinator shutdown (SIGINT/SIGTERM):** `http.Server.Shutdown` (stop taking
new requests, finish in-flight) → cancel the leader loops → `node.Shutdown`
(transfer Raft leadership first so a successor is ready, then stop Raft).

**Worker boot:** load config → connect Postgres (for the handler's effects) →
build handler → start metrics/health server → run the lease loop.

**Worker shutdown:** stop leasing new jobs, let in-flight jobs finish and ack
under the worker's own context, then stop the metrics server. This is why a
`docker stop` (which sends SIGTERM) drains cleanly, while `docker kill`
(SIGKILL) is what the chaos test uses to simulate a hard crash that the
visibility timeout must recover from.
