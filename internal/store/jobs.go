package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/distqueue/distqueue/internal/model"
	"github.com/jackc/pgx/v5"
)

// ErrNotFound is returned when a job lookup misses.
var ErrNotFound = errors.New("job not found")

// jobColumns is the canonical SELECT list, kept in one place so every scan
// matches. Order MUST match scanJob.
const jobColumns = `id, idempotency_key, queue, payload, status, attempts,
	max_attempts, priority, visible_at, lease_expires_at, locked_by,
	last_error, result, created_at, updated_at`

// scanJob reads one row in jobColumns order. JSONB columns are scanned into
// []byte then unmarshalled, which avoids pgx needing a registered type.
func scanJob(row pgx.Row) (*model.Job, error) {
	var j model.Job
	var payload, result []byte
	if err := row.Scan(
		&j.ID, &j.IdempotencyKey, &j.Queue, &payload, &j.Status, &j.Attempts,
		&j.MaxAttempts, &j.Priority, &j.VisibleAt, &j.LeaseExpiresAt, &j.LockedBy,
		&j.LastError, &result, &j.CreatedAt, &j.UpdatedAt,
	); err != nil {
		return nil, err
	}
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &j.Payload)
	}
	if len(result) > 0 {
		_ = json.Unmarshal(result, &j.Result)
	}
	return &j, nil
}

// Enqueue inserts a job, or returns the existing one if the idempotency key is
// already present. This is the producer-side dedup: a retried submit is a safe
// no-op. The bool return reports whether a NEW job was created (false == deduped).
//
// We use INSERT ... ON CONFLICT DO NOTHING and then, on conflict, SELECT the
// existing row. We do NOT use ON CONFLICT DO UPDATE because re-submitting must
// never reset the state/attempts of an already-running or finished job.
func (s *Store) Enqueue(ctx context.Context, req model.SubmitRequest) (*model.Job, bool, error) {
	if req.Queue == "" {
		req.Queue = "default"
	}
	if req.MaxAttempts <= 0 {
		req.MaxAttempts = 5
	}
	payload, err := json.Marshal(req.Payload)
	if err != nil {
		return nil, false, fmt.Errorf("marshal payload: %w", err)
	}

	row := s.pool.QueryRow(ctx, `
		INSERT INTO jobs (idempotency_key, queue, payload, max_attempts, priority)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING `+jobColumns, req.IdempotencyKey, req.Queue, payload, req.MaxAttempts, req.Priority)

	job, err := scanJob(row)
	if err == nil {
		return job, true, nil // newly created
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, fmt.Errorf("insert job: %w", err)
	}
	// Conflict path: a row with this key already exists; return it.
	existing, err := s.GetByIdempotencyKey(ctx, req.IdempotencyKey)
	if err != nil {
		return nil, false, err
	}
	return existing, false, nil
}

// Lease atomically claims up to max eligible jobs for a worker and sets the
// visibility timeout. This is THE concurrency-correctness query.
//
// FOR UPDATE SKIP LOCKED is what lets many workers (and many coordinators) call
// this simultaneously without two of them grabbing the same job: each
// transaction locks the rows it selects and SKIPs rows another transaction has
// already locked. No application-level locking, no Redis, no Raft needed for
// the dequeue itself — Postgres serializes it.
//
// attempts is incremented here (at delivery), so a crash mid-job still counts.
func (s *Store) Lease(ctx context.Context, queue, workerID string, max int, visibility time.Duration) ([]*model.Job, error) {
	if max <= 0 {
		max = 1
	}
	visSecs := int(visibility.Seconds())
	if visSecs <= 0 {
		visSecs = 30
	}

	// The CTE selects+locks the candidate ids, then the UPDATE flips them to
	// leased in the same statement/transaction. RETURNING gives us the full
	// rows to hand back to the worker.
	rows, err := s.pool.Query(ctx, `
		WITH candidate AS (
			SELECT id AS cid FROM jobs
			WHERE queue = $1
			  AND status = 'pending'
			  AND visible_at <= now()
			ORDER BY priority DESC, visible_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT $2
		)
		UPDATE jobs j
		SET status           = 'leased',
		    locked_by        = $3,
		    lease_expires_at = now() + make_interval(secs => $4),
		    attempts         = j.attempts + 1,
		    updated_at       = now()
		FROM candidate
		WHERE j.id = candidate.cid
		RETURNING `+jobColumns, queue, max, workerID, visSecs)
	if err != nil {
		return nil, fmt.Errorf("lease query: %w", err)
	}
	defer rows.Close()

	var out []*model.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("scan leased job: %w", err)
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// Ack marks a leased job succeeded. The WHERE clause is a FENCE: it only
// succeeds if the job is still 'leased' AND still locked_by this worker. If the
// visibility timeout already fired and another worker took over, locked_by no
// longer matches and Ack reports lease-lost — preventing a slow/zombie worker
// from marking a job done that someone else is now (re)running.
//
// Returns true if the ack landed, false if the lease was lost.
func (s *Store) Ack(ctx context.Context, jobID int64, workerID string, result map[string]any) (bool, error) {
	res, err := json.Marshal(result)
	if err != nil {
		return false, fmt.Errorf("marshal result: %w", err)
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'succeeded', result = $1, locked_by = NULL,
		    lease_expires_at = NULL, updated_at = now()
		WHERE id = $2 AND status = 'leased' AND locked_by = $3`,
		res, jobID, workerID)
	if err != nil {
		return false, fmt.Errorf("ack: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// NackResult describes what the coordinator decided to do with a failed attempt.
type NackResult struct {
	Applied       bool // false => lease was lost (fenced out)
	DeadLetter    bool // true => moved to DLQ
	NextVisibleAt time.Time
}

// Nack handles a failed attempt with the same lease fence as Ack. It decides
// retry-with-backoff vs dead-letter based on attempts already spent:
//   - attempts >= max_attempts  -> status 'dead' (DLQ)
//   - otherwise                 -> status 'pending', visible_at pushed out by
//     the caller-computed backoff so it is retried later.
func (s *Store) Nack(ctx context.Context, jobID int64, workerID, errMsg string, backoff time.Duration) (NackResult, error) {
	backoffSecs := int(backoff.Seconds())
	if backoffSecs < 0 {
		backoffSecs = 0
	}
	var status model.Status
	var visibleAt time.Time
	row := s.pool.QueryRow(ctx, `
		UPDATE jobs
		SET status = CASE WHEN attempts >= max_attempts THEN 'dead'::job_status
		                  ELSE 'pending'::job_status END,
		    visible_at = CASE WHEN attempts >= max_attempts THEN visible_at
		                      ELSE now() + make_interval(secs => $4) END,
		    locked_by = NULL,
		    lease_expires_at = NULL,
		    last_error = $2,
		    updated_at = now()
		WHERE id = $1 AND status = 'leased' AND locked_by = $3
		RETURNING status, visible_at`,
		jobID, errMsg, workerID, backoffSecs)
	if err := row.Scan(&status, &visibleAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return NackResult{Applied: false}, nil // lease lost
		}
		return NackResult{}, fmt.Errorf("nack: %w", err)
	}
	return NackResult{Applied: true, DeadLetter: status == model.StatusDead, NextVisibleAt: visibleAt}, nil
}

// SweepExpiredLeases reclaims leased jobs whose visibility timeout passed. This
// is the mechanism that makes a crashed worker's in-flight job re-runnable: the
// row flips back to pending and visible_at = now(), so the next Lease picks it
// up. Returns the number reclaimed (drives the visibility-timeout metric).
//
// IMPORTANT: only the Raft leader calls this. If every coordinator swept, they
// would race and the metric/Raft accounting would double-count. Postgres would
// stay correct (the UPDATE is idempotent), but running it once is cleaner.
func (s *Store) SweepExpiredLeases(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending', locked_by = NULL, lease_expires_at = NULL,
		    visible_at = now(), updated_at = now()
		WHERE status = 'leased' AND lease_expires_at < now()`)
	if err != nil {
		return 0, fmt.Errorf("sweep: %w", err)
	}
	return tag.RowsAffected(), nil
}

// GetByID fetches a single job.
func (s *Store) GetByID(ctx context.Context, id int64) (*model.Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id=$1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return job, err
}

// GetByIdempotencyKey fetches a job by its dedup key.
func (s *Store) GetByIdempotencyKey(ctx context.Context, key string) (*model.Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE idempotency_key=$1`, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return job, err
}

// Stats returns queue depth per state in a single scan of the small partial
// indexes. Used for /stats, backpressure, and the QueueDepth gauges.
func (s *Store) Stats(ctx context.Context) (model.Stats, error) {
	var st model.Stats
	err := s.pool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE status='pending'),
			count(*) FILTER (WHERE status='leased'),
			count(*) FILTER (WHERE status='dead')
		FROM jobs`).Scan(&st.Pending, &st.Leased, &st.Dead)
	if err != nil {
		return st, fmt.Errorf("stats: %w", err)
	}
	return st, nil
}

// PendingDepth is a cheaper query for the hot backpressure check (uses the
// partial dispatch index, counts only pending rows).
func (s *Store) PendingDepth(ctx context.Context) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status='pending'`).Scan(&n)
	return n, err
}

// ListDead returns dead-letter jobs (most recent first) for inspection.
func (s *Store) ListDead(ctx context.Context, limit int) ([]*model.Job, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs WHERE status='dead' ORDER BY updated_at DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*model.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// RequeueDead moves a dead job back to pending (manual DLQ replay). It resets
// attempts to 0 so the operator gets a fresh retry budget after fixing the bug.
func (s *Store) RequeueDead(ctx context.Context, id int64) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET status='pending', attempts=0, visible_at=now(),
		    last_error=NULL, updated_at=now()
		WHERE id=$1 AND status='dead'`, id)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}
