// Package metrics centralizes every Prometheus collector so the names/labels
// live in exactly one place. The Grafana dashboard (deploy/grafana) is wired to
// these exact metric names — if you rename one here, update the dashboard JSON.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// JobsSubmitted counts accepted enqueues (not 429-rejected ones).
	JobsSubmitted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "distqueue_jobs_submitted_total",
		Help: "Total jobs accepted for enqueue (excludes deduped + backpressured).",
	})

	// JobsDeduped counts submits that hit an existing idempotency key.
	JobsDeduped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "distqueue_jobs_deduped_total",
		Help: "Submits short-circuited because the idempotency key already existed.",
	})

	// JobsLeased counts every lease (delivery). Because of at-least-once, this
	// can exceed JobsSubmitted — the gap is your redelivery rate.
	JobsLeased = promauto.NewCounter(prometheus.CounterOpts{
		Name: "distqueue_jobs_leased_total",
		Help: "Total job leases handed to workers (deliveries). May exceed submissions.",
	})

	// JobsCompleted is labelled by terminal result so one query gives success,
	// retry-fail, and dead breakdowns.
	JobsCompleted = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "distqueue_jobs_completed_total",
		Help: "Jobs reaching a per-attempt completion, by result.",
	}, []string{"result"}) // result = succeeded|retried|dead

	// JobsRetried counts attempts that were rescheduled with backoff.
	JobsRetried = promauto.NewCounter(prometheus.CounterOpts{
		Name: "distqueue_jobs_retried_total",
		Help: "Failed attempts rescheduled with exponential backoff.",
	})

	// JobsDeadLettered counts jobs that exhausted max_attempts.
	JobsDeadLettered = promauto.NewCounter(prometheus.CounterOpts{
		Name: "distqueue_jobs_deadlettered_total",
		Help: "Jobs moved to the dead-letter queue after exhausting retries.",
	})

	// VisibilityTimeouts counts jobs the sweeper reclaimed from crashed/slow
	// workers. A healthy cluster under no faults should keep this near zero.
	VisibilityTimeouts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "distqueue_visibility_timeouts_total",
		Help: "Leased jobs reclaimed by the sweeper after the visibility timeout expired.",
	})

	// BackpressureRejections counts 429s.
	BackpressureRejections = promauto.NewCounter(prometheus.CounterOpts{
		Name: "distqueue_backpressure_rejections_total",
		Help: "Enqueues rejected with HTTP 429 due to backpressure.",
	})

	// JobDuration is end-to-end latency: created_at -> succeeded. Buckets are
	// tuned for sub-second to multi-second jobs; adjust for your workload.
	JobDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "distqueue_job_duration_seconds",
		Help:    "End-to-end job latency from submission to success (queue wait + processing).",
		Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
	})

	// QueueDepth is a gauge per state, the primary "how backed up am I" signal.
	QueueDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "distqueue_queue_depth",
		Help: "Current number of jobs in each state.",
	}, []string{"state"}) // state = pending|leased|dead

	// RaftIsLeader is 1 on the current Raft leader, 0 elsewhere. Summing this
	// across the cluster should always equal 1 (a split brain shows as 0 or 2).
	RaftIsLeader = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "distqueue_raft_is_leader",
		Help: "1 if this coordinator is the current Raft leader, else 0.",
	})

	// ---- Worker-side metrics ----

	// WorkerJobsProcessed is labelled by outcome from the worker's POV.
	WorkerJobsProcessed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "distqueue_worker_jobs_processed_total",
		Help: "Jobs a worker finished executing, by outcome.",
	}, []string{"outcome"}) // outcome = ok|error|lease_lost

	// WorkerInflight is how many jobs this worker is actively running.
	WorkerInflight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "distqueue_worker_inflight",
		Help: "Jobs currently executing on this worker.",
	})
)
