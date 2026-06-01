#!/usr/bin/env bash
#
# scripts/demo.sh — a guided, asciinema-recordable tour of DistQueue.
#
# It brings up the cluster (if needed), submits a batch of jobs including a
# deliberately flaky one, kills a worker mid-flight to show the visibility
# timeout re-deliver the in-flight job, kills the Raft leader to show the
# cluster stay available, and finishes by showing a poison job land in the
# dead-letter queue. Every step is narrated and paced for a screencast.
#
# Record with:
#   asciinema rec -c './scripts/demo.sh' distqueue-demo.cast
#
# Requirements: docker (compose v2 or v1), curl, jq.

set -euo pipefail

# --- Resolve docker compose v2 vs v1, same probe the chaos script uses. -------
if docker compose version >/dev/null 2>&1; then
  DC="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
  DC="docker-compose"
else
  echo "FATAL: need docker compose (v2) or docker-compose (v1) on PATH" >&2
  exit 1
fi

COORD="${COORD:-http://localhost:8080}"   # coord1, published on the host
COORD2="${COORD2:-http://localhost:8081}" # coord2, used to prove availability
PAUSE="${PAUSE:-2}"                        # seconds between narrated steps

# --- Tiny presentation helpers. ----------------------------------------------
c_reset=$'\033[0m'; c_cyan=$'\033[36m'; c_green=$'\033[32m'; c_yellow=$'\033[33m'; c_bold=$'\033[1m'

say()  { echo; echo "${c_cyan}${c_bold}=== $* ===${c_reset}"; }
note() { echo "${c_yellow}# $*${c_reset}"; }
run()  { echo "${c_green}\$ $*${c_reset}"; eval "$*"; }
pause(){ sleep "$PAUSE"; }

stats() {
  # Compact one-line view of the live (Postgres-truth) queue depths.
  curl -s "$COORD/api/v1/stats" \
    | jq -c '{pending: .live.pending, leased: .live.leased, dead: .live.dead, requeued_lifetime: .requeued_lifetime}'
}

leader_addr() {
  # Ask any coordinator who the current Raft leader is (e.g. "coord2:9080").
  curl -s "$COORD/api/v1/cluster" | jq -r '.leader_address'
}

wait_drain() {
  # Poll until pending+leased hit zero or we time out.
  local deadline=$((SECONDS + ${1:-60}))
  while (( SECONDS < deadline )); do
    local p l
    p=$(curl -s "$COORD/api/v1/stats" | jq -r '.live.pending')
    l=$(curl -s "$COORD/api/v1/stats" | jq -r '.live.leased')
    [[ "$p" == "0" && "$l" == "0" ]] && return 0
    sleep 1
  done
  return 1
}

submit() {
  # submit <key> <json-payload> [max_attempts]
  local key="$1" payload="$2" max="${3:-5}"
  curl -s -o /dev/null -w "%{http_code}" \
    -X POST "$COORD/api/v1/jobs" \
    -H 'Content-Type: application/json' \
    -d "{\"idempotency_key\":\"$key\",\"queue\":\"default\",\"payload\":$payload,\"max_attempts\":$max}"
}

# -----------------------------------------------------------------------------
say "DistQueue demo"
note "A distributed, fault-tolerant task queue. Postgres is the durable source"
note "of truth; hashicorp/raft coordinates the singleton sweeper across 3 nodes."
pause

# --- 1. Make sure the cluster is up. -----------------------------------------
say "1. Ensure the cluster is running"
if ! curl -fs "$COORD/readyz" >/dev/null 2>&1; then
  note "Cluster not reachable — bringing it up (this builds images on first run)."
  run "$DC up --build -d --scale worker=4"
  note "Waiting for coord1 to report ready..."
  until curl -fs "$COORD/readyz" >/dev/null 2>&1; do sleep 2; done
else
  note "Cluster already up."
fi
pause

run "$DC ps"
pause

# --- 2. Show the cluster topology + who holds leadership. --------------------
say "2. Cluster state and Raft leadership"
run "curl -s $COORD/api/v1/cluster | jq ."
note "All 3 coordinators serve the full API. Only the leader runs the"
note "visibility-timeout sweeper and the stats publisher."
pause

# --- 3. Submit a batch of normal jobs. ---------------------------------------
say "3. Submit 20 normal jobs"
note "Each job carries an idempotency key. Re-submitting the same key is a no-op,"
note "so producer retries never create duplicate work."
for i in $(seq 1 20); do
  code=$(submit "demo-normal-$i" '{"n":'"$i"'}')
  printf 'submit demo-normal-%-2s -> HTTP %s\n' "$i" "$code"
done
pause

note "Re-submit one of them to show producer-side dedup (expect HTTP 200, not 201):"
run "submit demo-normal-1 '{\"n\":1}'; echo"
pause

run "stats"
pause

# --- 4. Kill a worker mid-flight; visibility timeout re-delivers. ------------
say "4. Submit slow jobs, then kill a worker mid-execution"
note "These jobs sleep, so they will be in-flight ('leased') when we kill a worker."
for i in $(seq 1 8); do
  submit "demo-slow-$i" '{"sleep_ms":4000}' >/dev/null
  printf 'submit demo-slow-%s\n' "$i"
done
note "Let workers lease them..."
sleep 3
run "stats"

note "Now hard-kill one worker container while it holds leases:"
victim=$($DC ps -q worker | head -n1)
run "docker kill $victim"
note "Its leases will expire; the leader's sweeper requeues them automatically."
note "Watch 'requeued_lifetime' climb and the jobs still finish:"
for _ in $(seq 1 8); do echo "  $(stats)"; sleep 2; done
pause

# --- 5. Kill the Raft leader; cluster stays available. -----------------------
say "5. Kill the Raft leader — cluster stays up"
leader="$(leader_addr)"; leader_svc="${leader%%:*}"
note "Current leader is: $leader (container: $leader_svc)"
run "$DC kill $leader_svc"
note "Submitting through coord2 immediately (no client-side failover needed):"
run "curl -s -o /dev/null -w 'submit via coord2 -> HTTP %{http_code}\n' \
  -X POST $COORD2/api/v1/jobs -H 'Content-Type: application/json' \
  -d '{\"idempotency_key\":\"demo-after-leader-death\",\"queue\":\"default\",\"payload\":{}}'"
note "Waiting for a new leader to be elected by the surviving two..."
for _ in $(seq 1 10); do
  nl="$(curl -s $COORD2/api/v1/cluster | jq -r '.leader_address')"
  echo "  leader is now: $nl"
  [[ -n "$nl" && "$nl" != "null" && "$nl" != "$leader" ]] && break
  sleep 2
done
note "Bring the old leader back as a follower:"
run "$DC start $leader_svc"
pause

# --- 6. Poison job -> dead-letter queue. -------------------------------------
say "6. Poison job goes to the dead-letter queue"
note "This job always fails. After max_attempts (set to 3) it is dead-lettered,"
note "with exponential backoff between attempts — it never blocks the queue."
run "submit demo-poison '{\"fail\":true}' 3; echo"
note "Waiting for retries to exhaust..."
for _ in $(seq 1 10); do echo "  $(stats)"; sleep 3; done
run "curl -s $COORD/api/v1/dlq | jq '.[] | {idempotency_key, attempts, last_error}'"
pause

# --- 7. Drain + final accounting. --------------------------------------------
say "7. Drain and final state"
note "Waiting for all non-poison jobs to finish..."
wait_drain 60 || true
run "stats"
note "pending=0, leased=0; the only 'dead' job is the intentional poison one."
pause

say "Demo complete"
note "Open Grafana at http://localhost:3000 (anonymous) for queue depth,"
note "throughput, p95 latency, retries and DLQ size over the run."
note "Tear down with:  $DC down -v"
