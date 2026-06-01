// Package model holds the domain types shared across the coordinator, worker,
// API, and Raft FSM. Keeping these in one dependency-free package avoids import
// cycles between the store, api, and raftnode packages.
package model

import "time"

// Status is the lifecycle state of a job. We model it as a small closed set of
// strings (matching the Postgres ENUM) rather than ints so that logs, API
// responses, and DB rows all read identically — easier to debug at 3am.
type Status string

const (
	// StatusPending: eligible to be leased once VisibleAt <= now().
	StatusPending Status = "pending"
	// StatusLeased: handed to a worker; invisible until the lease expires or
	// the worker acks/nacks. This is the "visibility timeout" window.
	StatusLeased Status = "leased"
	// StatusSucceeded: terminal success.
	StatusSucceeded Status = "succeeded"
	// StatusFailed is a transient per-attempt failure marker. We do not persist
	// it as a long-lived state (a failed attempt goes back to pending with a
	// backoff, or to dead). It exists mainly for metrics labelling.
	StatusFailed Status = "failed"
	// StatusDead: exhausted max_attempts. Lives in the dead-letter queue.
	StatusDead Status = "dead"
)

// Job is the canonical representation of a unit of work. It mirrors the `jobs`
// table one-to-one. Times are UTC; the DB stores TIMESTAMPTZ.
type Job struct {
	ID             int64          `json:"id"`
	IdempotencyKey string         `json:"idempotency_key"`
	Queue          string         `json:"queue"`
	Payload        map[string]any `json:"payload"`
	Status         Status         `json:"status"`
	Attempts       int            `json:"attempts"`
	MaxAttempts    int            `json:"max_attempts"`
	Priority       int            `json:"priority"`
	VisibleAt      time.Time      `json:"visible_at"`
	LeaseExpiresAt *time.Time     `json:"lease_expires_at,omitempty"`
	LockedBy       *string        `json:"locked_by,omitempty"`
	LastError      *string        `json:"last_error,omitempty"`
	Result         map[string]any `json:"result,omitempty"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
}

// SubmitRequest is the HTTP body for enqueuing a job.
type SubmitRequest struct {
	// IdempotencyKey is the dedup token. If two submits share a key, the second
	// is a no-op that returns the original job. This is the producer-side half
	// of our exactly-once-side-effects story (the worker enforces the other
	// half). If empty, the API generates a UUID (which means the caller opted
	// out of dedup and accepts that retried submits create new jobs).
	IdempotencyKey string         `json:"idempotency_key"`
	Queue          string         `json:"queue"`
	Payload        map[string]any `json:"payload"`
	MaxAttempts    int            `json:"max_attempts"`
	Priority       int            `json:"priority"`
}

// LeaseRequest is how a worker pulls work. It is the analogue of SQS
// ReceiveMessage: "give me up to MaxJobs jobs and hide them for
// VisibilityTimeoutSeconds while I work."
type LeaseRequest struct {
	Queue                    string `json:"queue"`
	WorkerID                 string `json:"worker_id"`
	MaxJobs                  int    `json:"max_jobs"`
	VisibilityTimeoutSeconds int    `json:"visibility_timeout_seconds"`
}

// AckRequest reports a successful execution. WorkerID is required so the
// coordinator can fence out a zombie worker whose lease was already stolen.
type AckRequest struct {
	JobID    int64          `json:"job_id"`
	WorkerID string         `json:"worker_id"`
	Result   map[string]any `json:"result"`
}

// NackRequest reports a failed execution; the coordinator decides retry-vs-dead.
type NackRequest struct {
	JobID    int64  `json:"job_id"`
	WorkerID string `json:"worker_id"`
	Error    string `json:"error"`
}

// Stats is a point-in-time snapshot of queue health, used by the /stats
// endpoint and to drive backpressure decisions.
type Stats struct {
	Pending int64 `json:"pending"`
	Leased  int64 `json:"leased"`
	Dead    int64 `json:"dead"`
}

// ---- Raft FSM command types ----------------------------------------------
//
// These travel through the replicated Raft log. IMPORTANT: Raft is NOT our
// durability layer for jobs — Postgres is. Raft replicates *operational /
// coordination state* (who's leader, cluster-wide observability counters,
// backpressure config) so that (a) exactly one node runs the singleton
// sweeper/scheduler loops and (b) a newly elected leader has warm, consistent
// cluster state without a cold Postgres scan. If the entire Raft cluster were
// wiped, every job is still safe in Postgres.

// CommandType discriminates the FSM command payload.
type CommandType string

const (
	// CmdUpdateStats publishes the leader's authoritative queue snapshot to all
	// replicas so any node can serve consistent /cluster reads.
	CmdUpdateStats CommandType = "update_stats"
	// CmdRecordSweep records that the visibility-timeout sweeper requeued N jobs.
	CmdRecordSweep CommandType = "record_sweep"
	// CmdSetBackpressure replicates the backpressure threshold/enabled flag so a
	// runtime config change made on the leader is durable across failover.
	CmdSetBackpressure CommandType = "set_backpressure"
)

// Command is the envelope serialized into the Raft log.
type Command struct {
	Type CommandType `json:"type"`
	// Stats is set for CmdUpdateStats.
	Stats *Stats `json:"stats,omitempty"`
	// Requeued is set for CmdRecordSweep.
	Requeued int64 `json:"requeued,omitempty"`
	// Backpressure fields for CmdSetBackpressure.
	BackpressureMaxDepth int64 `json:"backpressure_max_depth,omitempty"`
	BackpressureEnabled  bool  `json:"backpressure_enabled,omitempty"`
}
