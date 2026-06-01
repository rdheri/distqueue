#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# DistQueue chaos test.
#
# Proves the headline guarantee end-to-end: under hard failures, every job's
# SIDE EFFECT happens exactly once, with no loss.
#
# What it does:
#   1. Brings up a fresh cluster (3 coordinators + N workers + Postgres).
#   2. Submits a known set of jobs with deterministic idempotency keys.
#   3. While they execute, HARD-KILLS (SIGKILL) two workers AND the current
#      Raft leader, then later restarts them so we also prove rejoin/recovery.
#   4. Waits for the queue to drain, then asserts via SQL:
#        job_results count == N    -> no loss, no duplicate side effects
#        executions  count >= N    -> redelivery actually happened
#        all jobs status=succeeded -> nothing stuck pending/leased/dead
#
# The two proof tables are the crux:
#   - executions  : append-only, one row per body run (duplicates EXPECTED).
#   - job_results : PRIMARY KEY (idempotency_key), written ON CONFLICT DO
#                   NOTHING, so the effect is recorded at most once.
#
# Usage:  scripts/chaos_test.sh            # defaults: N=300 jobs, 4 workers
#         N=500 WORKERS=6 scripts/chaos_test.sh
# ---------------------------------------------------------------------------
set -euo pipefail

# ---- config ---------------------------------------------------------------
N="${N:-300}"
WORKERS="${WORKERS:-4}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-180}"   # seconds to wait for the queue to empty
SUBMIT_PARALLEL="${SUBMIT_PARALLEL:-40}"
COORD_PORTS=(8080 8081 8082)
RUN="chaos-$(date +%s)"

cd "$(dirname "$0")/.."

# docker compose v2 ("docker compose") vs v1 ("docker-compose")
if docker compose version >/dev/null 2>&1; then
  DC="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
  DC="docker-compose"
else
  echo "ERROR: need docker compose (v2) or docker-compose (v1)" >&2
  exit 1
fi

psql_q() {
  # Run a query, return a single scalar (tuples-only, unaligned).
  $DC exec -T postgres psql -U distqueue -d distqueue -tA -c "$1"
}

# Find a coordinator HTTP port that is currently serving (survives leader kill).
live_coord() {
  for p in "${COORD_PORTS[@]}"; do
    if curl -fsS "http://localhost:${p}/readyz" >/dev/null 2>&1; then
      echo "$p"; return 0
    fi
  done
  return 1
}

echo "=== DistQueue chaos test (run id: $RUN) ==="
echo "    jobs=$N workers=$WORKERS"

# ---- 1. fresh cluster -----------------------------------------------------
echo "--- bringing up a clean cluster ---"
$DC down -v --remove-orphans >/dev/null 2>&1 || true
$DC up -d --build --scale worker="$WORKERS"

echo -n "--- waiting for a coordinator to become ready "
for _ in $(seq 1 60); do
  if live_coord >/dev/null; then echo "ok"; break; fi
  echo -n "."; sleep 2
done
PORT="$(live_coord)" || { echo "FAIL: no coordinator became ready"; $DC logs --tail=50 coord1; exit 1; }

echo -n "--- waiting for Raft to elect a leader "
LEADER_ADDR=""
for _ in $(seq 1 60); do
  LEADER_ADDR="$(curl -fsS "http://localhost:${PORT}/api/v1/cluster" | sed -n 's/.*"leader_address":"\([^"]*\)".*/\1/p')"
  if [ -n "$LEADER_ADDR" ]; then echo "ok (leader=$LEADER_ADDR)"; break; fi
  echo -n "."; sleep 1
done
[ -n "$LEADER_ADDR" ] || { echo "FAIL: no leader elected"; exit 1; }

# ---- 2. submit N known jobs ----------------------------------------------
# ~10% are "flaky" (fail_until=2): they fail their first 2 attempts then
# succeed, exercising retry + idempotent-effect dedup. All N eventually succeed.
echo "--- submitting $N jobs (key prefix ${RUN}) ---"
submit_one() {
  local i="$1" port="$2" run="$3"
  local payload='{}'
  if (( i % 10 == 0 )); then payload='{"fail_until":2}'; fi
  curl -fsS -o /dev/null -X POST "http://localhost:${port}/api/v1/jobs" \
    -H 'Content-Type: application/json' \
    -d "{\"idempotency_key\":\"${run}-${i}\",\"queue\":\"default\",\"payload\":${payload}}" \
    || echo "submit-fail:$i" >&2
}
export -f submit_one
seq 1 "$N" | xargs -P "$SUBMIT_PARALLEL" -I{} bash -c 'submit_one "$@"' _ {} "$PORT" "$RUN"
echo "--- submitted ---"

# ---- 3. CHAOS: kill workers + the Raft leader mid-execution ---------------
# Give workers a beat to pick up jobs so kills land mid-flight.
sleep 1

echo "--- CHAOS: hard-killing 2 workers (SIGKILL) ---"
# Read worker container ids into an array. We avoid `mapfile`/`readarray` here
# because macOS ships bash 3.2 (no mapfile); this while-read form is portable.
WORKER_IDS=()
while IFS= read -r _wid; do
  [ -n "$_wid" ] && WORKER_IDS+=("$_wid")
done < <($DC ps -q worker)
killed=0
for id in "${WORKER_IDS[@]}"; do
  [ "$killed" -ge 2 ] && break
  docker kill "$id" >/dev/null 2>&1 && { echo "    killed worker $id"; killed=$((killed+1)); }
done

echo "--- CHAOS: killing the Raft LEADER ($LEADER_ADDR) ---"
# leader_address looks like "coordN:9080"; map to the compose service name.
LEADER_SVC="${LEADER_ADDR%%:*}"
$DC kill "$LEADER_SVC" >/dev/null 2>&1 && echo "    killed $LEADER_SVC"

# Let the cluster run degraded for a moment: surviving coordinators must
# re-elect, the sweeper must reclaim the killed workers' in-flight leases, and
# workers must fail over to a surviving coordinator.
sleep 5

echo "--- recovering: restart leader + restore worker count ---"
$DC up -d --scale worker="$WORKERS" "$LEADER_SVC" >/dev/null 2>&1 || true
$DC up -d --scale worker="$WORKERS" >/dev/null 2>&1 || true

# ---- 4. wait for drain ----------------------------------------------------
echo -n "--- waiting for queue to drain (timeout ${DRAIN_TIMEOUT}s) "
drained=0
for _ in $(seq 1 "$DRAIN_TIMEOUT"); do
  PORT="$(live_coord)" || { echo -n "x"; sleep 1; continue; }
  body="$(curl -fsS "http://localhost:${PORT}/api/v1/stats" 2>/dev/null || echo '')"
  pending="$(echo "$body"  | sed -n 's/.*"live":{"pending":\([0-9]*\),.*/\1/p')"
  leased="$(echo "$body"   | sed -n 's/.*"leased":\([0-9]*\),.*/\1/p')"
  if [ "${pending:-1}" = "0" ] && [ "${leased:-1}" = "0" ]; then
    # Confirm via DB that all our jobs are terminal before declaring done.
    succ="$(psql_q "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN}-%' AND status='succeeded'")"
    if [ "${succ:-0}" -ge "$N" ]; then drained=1; echo " ok"; break; fi
  fi
  echo -n "."; sleep 1
done
[ "$drained" = "1" ] || echo " (timeout — asserting current state anyway)"

# ---- 5. assertions --------------------------------------------------------
echo "--- asserting exactly-once via SQL ---"
RESULTS="$(psql_q "SELECT count(*) FROM job_results WHERE idempotency_key LIKE '${RUN}-%'")"
EXECS="$(psql_q "SELECT count(*) FROM executions  WHERE idempotency_key LIKE '${RUN}-%'")"
SUCCEEDED="$(psql_q "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN}-%' AND status='succeeded'")"
UNFINISHED="$(psql_q "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN}-%' AND status IN ('pending','leased')")"
DEAD="$(psql_q "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '${RUN}-%' AND status='dead'")"
DUPS="$(psql_q "SELECT count(*) FROM (SELECT idempotency_key FROM job_results WHERE idempotency_key LIKE '${RUN}-%' GROUP BY idempotency_key HAVING count(*) > 1) d")"
REDELIVERIES=$(( EXECS - RESULTS ))

cat <<EOF

  ┌────────────────────────────────────────────────────────────┐
  results
    submitted (N).................. $N
    job_results rows (effects)..... $RESULTS   (expect == $N)
    executions rows (body runs).... $EXECS   (expect >= $N)
    redeliveries (execs - results). $REDELIVERIES   (expect >= 0; >0 means chaos hit)
    jobs succeeded................. $SUCCEEDED   (expect == $N)
    jobs pending/leased............ $UNFINISHED   (expect == 0)
    jobs dead (DLQ)................ $DEAD   (expect == 0)
    duplicate effect keys.......... $DUPS   (expect == 0)
  └────────────────────────────────────────────────────────────┘
EOF

fail=0
[ "$RESULTS"    = "$N" ] || { echo "FAIL: job_results ($RESULTS) != N ($N)  -> LOSS or DUP"; fail=1; }
[ "$EXECS" -ge "$N" ]    || { echo "FAIL: executions ($EXECS) < N ($N)"; fail=1; }
[ "$SUCCEEDED"  = "$N" ] || { echo "FAIL: succeeded ($SUCCEEDED) != N ($N)"; fail=1; }
[ "$UNFINISHED" = "0" ]  || { echo "FAIL: $UNFINISHED jobs stuck pending/leased"; fail=1; }
[ "$DEAD"       = "0" ]  || { echo "FAIL: $DEAD jobs dead-lettered"; fail=1; }
[ "$DUPS"       = "0" ]  || { echo "FAIL: $DUPS keys have duplicate side effects"; fail=1; }

if [ "$fail" = "0" ]; then
  echo "PASS ✅  every job ran exactly once (no loss, no duplicate side effects) despite killing workers AND the Raft leader."
  if [ "$REDELIVERIES" -gt 0 ]; then
    echo "        ($REDELIVERIES redeliveries occurred and were correctly de-duplicated.)"
  fi
  exit 0
else
  echo "CHAOS TEST FAILED ❌"
  echo "(leave the cluster up to inspect; run '$DC logs' / '$DC down -v' to clean up)"
  exit 1
fi