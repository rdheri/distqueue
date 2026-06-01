// Package config parses process configuration from environment variables. We
// use env vars (not flags/files) because the primary deployment target is
// docker-compose/Kubernetes, where env is the idiomatic 12-factor knob.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Coordinator holds all coordinator settings.
type Coordinator struct {
	NodeID        string // unique Raft server id, e.g. "coord1"
	HTTPAddr      string // address for the public HTTP/JSON API + /metrics
	RaftAddr      string // bind/advertise address for Raft TCP transport
	RaftDir       string // directory for Raft log/stable/snapshot stores
	RaftBootstrap bool   // true on exactly one node to bootstrap a fresh cluster
	// RaftPeers is the initial cluster membership, "id=host:port" comma list.
	// Only consulted on bootstrap; afterwards membership lives in the Raft log.
	RaftPeers []Peer

	PostgresDSN string

	// SweepInterval is how often the leader reclaims expired leases.
	SweepInterval time.Duration
	// StatsInterval is how often the leader recomputes queue depth + publishes
	// it through Raft and into Prometheus gauges.
	StatsInterval time.Duration

	// BackpressureMaxDepth: if pending depth exceeds this, enqueues get 429.
	// Zero disables backpressure.
	BackpressureMaxDepth int64
}

// Peer is one member of the initial Raft configuration.
type Peer struct {
	ID      string
	Address string
}

// Worker holds all worker settings.
type Worker struct {
	WorkerID string // defaults to hostname; must be unique per worker process
	// Coordinators is the ordered list of coordinator API base URLs. The worker
	// fails over across them, so killing one (or the leader) does not stop work.
	Coordinators      []string
	Queue             string
	Concurrency       int // number of jobs executed in parallel
	VisibilityTimeout time.Duration
	PollInterval      time.Duration // backoff when the queue is empty
	MetricsAddr       string        // address for /metrics + /healthz
	// PostgresDSN is used by the demo Handler for its idempotent side effect.
	// Real workers would talk to whatever their task touches; here it's Postgres.
	PostgresDSN string
	// JobSleep simulates real work duration so chaos kills land mid-execution.
	JobSleep time.Duration
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envInt64(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envDur(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		b, err := strconv.ParseBool(v)
		if err == nil {
			return b
		}
	}
	return def
}

// LoadCoordinator builds a Coordinator config from the environment.
func LoadCoordinator() (*Coordinator, error) {
	c := &Coordinator{
		NodeID:               env("NODE_ID", "coord1"),
		HTTPAddr:             env("HTTP_ADDR", ":8080"),
		RaftAddr:             env("RAFT_ADDR", "127.0.0.1:9080"),
		RaftDir:              env("RAFT_DIR", "/data/raft"),
		RaftBootstrap:        envBool("RAFT_BOOTSTRAP", false),
		PostgresDSN:          env("POSTGRES_DSN", "postgres://distqueue:distqueue@localhost:5432/distqueue?sslmode=disable"),
		SweepInterval:        envDur("SWEEP_INTERVAL", 2*time.Second),
		StatsInterval:        envDur("STATS_INTERVAL", 1*time.Second),
		BackpressureMaxDepth: envInt64("BACKPRESSURE_MAX_DEPTH", 10000),
	}
	peers, err := parsePeers(env("RAFT_PEERS", ""))
	if err != nil {
		return nil, err
	}
	c.RaftPeers = peers
	return c, nil
}

// parsePeers turns "coord1=coord1:9080,coord2=coord2:9080" into []Peer.
func parsePeers(s string) ([]Peer, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	var out []Peer
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid RAFT_PEERS entry %q (want id=host:port)", part)
		}
		out = append(out, Peer{ID: strings.TrimSpace(kv[0]), Address: strings.TrimSpace(kv[1])})
	}
	return out, nil
}

// LoadWorker builds a Worker config from the environment.
func LoadWorker() (*Worker, error) {
	hostname, _ := os.Hostname()
	w := &Worker{
		WorkerID:          env("WORKER_ID", hostname),
		Coordinators:      splitCSV(env("COORDINATORS", "http://localhost:8080")),
		Queue:             env("QUEUE", "default"),
		Concurrency:       envInt("CONCURRENCY", 4),
		VisibilityTimeout: envDur("VISIBILITY_TIMEOUT", 30*time.Second),
		PollInterval:      envDur("POLL_INTERVAL", 500*time.Millisecond),
		MetricsAddr:       env("METRICS_ADDR", ":9100"),
		PostgresDSN:       env("POSTGRES_DSN", "postgres://distqueue:distqueue@localhost:5432/distqueue?sslmode=disable"),
		JobSleep:          envDur("JOB_SLEEP", 200*time.Millisecond),
	}
	if len(w.Coordinators) == 0 {
		return nil, fmt.Errorf("COORDINATORS must list at least one coordinator URL")
	}
	if w.WorkerID == "" {
		return nil, fmt.Errorf("WORKER_ID is empty and hostname unavailable")
	}
	return w, nil
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, strings.TrimRight(p, "/"))
		}
	}
	return out
}
