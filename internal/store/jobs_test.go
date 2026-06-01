package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/distqueue/distqueue/internal/model"
)

// These tests exercise the correctness core against a REAL Postgres. They are
// skipped unless DISTQUEUE_TEST_DSN is set, so `go test ./...` stays hermetic in
// CI without a database. To run them:
//
//   docker compose up -d postgres
//   DISTQUEUE_TEST_DSN='postgres://distqueue:distqueue@localhost:5432/distqueue?sslmode=disable' \
//       go test ./internal/store/ -run Integration -v
//
// Each test isolates itself with a unique queue name + UUID idempotency keys so
// runs never collide, even against a shared/non-empty database.

func newTestStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	dsn := os.Getenv("DISTQUEUE_TEST_DSN")
	if dsn == "" {
		t.Skip("DISTQUEUE_TEST_DSN not set; skipping Postgres integration test")
	}
	ctx := context.Background()
	st, err := New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(st.Close)
	migCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := st.Migrate(migCtx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return st, ctx
}

func uniqueQueue(t *testing.T) string {
	t.Helper()
	return "test-" + uuid.NewString()
}

func TestIntegrationEnqueueIsIdempotent(t *testing.T) {
	st, ctx := newTestStore(t)
	key := uuid.NewString()
	q := uniqueQueue(t)

	j1, created1, err := st.Enqueue(ctx, model.SubmitRequest{IdempotencyKey: key, Queue: q, Payload: map[string]any{"n": 1}})
	if err != nil {
		t.Fatalf("first enqueue: %v", err)
	}
	if !created1 {
		t.Fatal("first enqueue should report created=true")
	}

	// Same key again: must be a no-op returning the SAME job, created=false.
	// This is the producer-side dedup half of exactly-once side effects.
	j2, created2, err := st.Enqueue(ctx, model.SubmitRequest{IdempotencyKey: key, Queue: q, Payload: map[string]any{"n": 2}})
	if err != nil {
		t.Fatalf("second enqueue: %v", err)
	}
	if created2 {
		t.Fatal("duplicate enqueue should report created=false")
	}
	if j1.ID != j2.ID {
		t.Fatalf("duplicate enqueue returned different id: %d vs %d", j1.ID, j2.ID)
	}
}

func TestIntegrationLeaseIncrementsAttemptsAndIsExclusive(t *testing.T) {
	st, ctx := newTestStore(t)
	q := uniqueQueue(t)
	if _, _, err := st.Enqueue(ctx, model.SubmitRequest{IdempotencyKey: uuid.NewString(), Queue: q}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	leased, err := st.Lease(ctx, q, "worker-A", 10, 30*time.Second)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if len(leased) != 1 {
		t.Fatalf("expected to lease 1 job, got %d", len(leased))
	}
	job := leased[0]
	if job.Status != model.StatusLeased {
		t.Fatalf("expected leased status, got %q", job.Status)
	}
	if job.Attempts != 1 {
		t.Fatalf("attempts should be incremented to 1 at lease time, got %d", job.Attempts)
	}
	if job.LockedBy == nil || *job.LockedBy != "worker-A" {
		t.Fatalf("locked_by not set to worker-A: %+v", job.LockedBy)
	}

	// A second lease finds nothing: the only job is now leased, not pending.
	again, err := st.Lease(ctx, q, "worker-B", 10, 30*time.Second)
	if err != nil {
		t.Fatalf("second lease: %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("expected no eligible jobs on second lease, got %d", len(again))
	}
}

func TestIntegrationAckIsFenced(t *testing.T) {
	st, ctx := newTestStore(t)
	q := uniqueQueue(t)
	if _, _, err := st.Enqueue(ctx, model.SubmitRequest{IdempotencyKey: uuid.NewString(), Queue: q}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	leased, err := st.Lease(ctx, q, "worker-A", 1, 30*time.Second)
	if err != nil || len(leased) != 1 {
		t.Fatalf("lease: %v len=%d", err, len(leased))
	}
	id := leased[0].ID

	// Wrong worker acks: fenced out, must report not-landed.
	landed, err := st.Ack(ctx, id, "worker-IMPOSTER", map[string]any{"ok": true})
	if err != nil {
		t.Fatalf("ack(imposter): %v", err)
	}
	if landed {
		t.Fatal("ack from a non-owning worker must NOT land (lease fence)")
	}

	// Correct worker acks: lands.
	landed, err = st.Ack(ctx, id, "worker-A", map[string]any{"ok": true})
	if err != nil {
		t.Fatalf("ack(owner): %v", err)
	}
	if !landed {
		t.Fatal("ack from the owning worker must land")
	}
	got, err := st.GetByID(ctx, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != model.StatusSucceeded {
		t.Fatalf("expected succeeded, got %q", got.Status)
	}
}

func TestIntegrationNackRetriesThenDeadLetters(t *testing.T) {
	st, ctx := newTestStore(t)
	q := uniqueQueue(t)
	// max_attempts = 2 so the second failure dead-letters.
	if _, _, err := st.Enqueue(ctx, model.SubmitRequest{IdempotencyKey: uuid.NewString(), Queue: q, MaxAttempts: 2}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	// Attempt 1: lease -> attempts=1 -> nack. 1 < 2, so it retries (pending).
	leased, _ := st.Lease(ctx, q, "w", 1, 30*time.Second)
	if len(leased) != 1 {
		t.Fatalf("attempt1 lease len=%d", len(leased))
	}
	// backoff=0 => visible immediately, so we can re-lease without sleeping.
	res, err := st.Nack(ctx, leased[0].ID, "w", "boom", 0)
	if err != nil {
		t.Fatalf("nack1: %v", err)
	}
	if !res.Applied || res.DeadLetter {
		t.Fatalf("attempt1 nack should retry, got %+v", res)
	}

	// Attempt 2: lease -> attempts=2 -> nack. 2 >= 2, so it dead-letters.
	leased, _ = st.Lease(ctx, q, "w", 1, 30*time.Second)
	if len(leased) != 1 {
		t.Fatalf("attempt2 lease len=%d", len(leased))
	}
	res, err = st.Nack(ctx, leased[0].ID, "w", "boom again", 0)
	if err != nil {
		t.Fatalf("nack2: %v", err)
	}
	if !res.Applied || !res.DeadLetter {
		t.Fatalf("attempt2 nack should dead-letter, got %+v", res)
	}
	got, _ := st.GetByID(ctx, leased[0].ID)
	if got.Status != model.StatusDead {
		t.Fatalf("expected dead status, got %q", got.Status)
	}
}

func TestIntegrationNackIsFenced(t *testing.T) {
	st, ctx := newTestStore(t)
	q := uniqueQueue(t)
	if _, _, err := st.Enqueue(ctx, model.SubmitRequest{IdempotencyKey: uuid.NewString(), Queue: q}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	leased, _ := st.Lease(ctx, q, "owner", 1, 30*time.Second)
	if len(leased) != 1 {
		t.Fatalf("lease len=%d", len(leased))
	}
	res, err := st.Nack(ctx, leased[0].ID, "imposter", "boom", 0)
	if err != nil {
		t.Fatalf("nack: %v", err)
	}
	if res.Applied {
		t.Fatal("nack from a non-owning worker must be fenced out (Applied=false)")
	}
}

func TestIntegrationSweepReclaimsExpiredLease(t *testing.T) {
	st, ctx := newTestStore(t)
	q := uniqueQueue(t)
	if _, _, err := st.Enqueue(ctx, model.SubmitRequest{IdempotencyKey: uuid.NewString(), Queue: q}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	leased, _ := st.Lease(ctx, q, "crashed-worker", 1, 30*time.Second)
	if len(leased) != 1 {
		t.Fatalf("lease len=%d", len(leased))
	}
	id := leased[0].ID

	// Simulate a crashed worker by forcing the lease into the past, rather than
	// sleeping out a 30s visibility window. This drives the exact SQL predicate
	// SweepExpiredLeases uses (lease_expires_at < now()).
	if _, err := st.Pool().Exec(ctx,
		`UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatalf("force-expire: %v", err)
	}

	n, err := st.SweepExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if n < 1 {
		t.Fatalf("expected at least 1 reclaimed lease, got %d", n)
	}
	got, _ := st.GetByID(ctx, id)
	if got.Status != model.StatusPending {
		t.Fatalf("reclaimed job should be pending again, got %q", got.Status)
	}
	if got.LockedBy != nil {
		t.Fatalf("reclaimed job should have no locked_by, got %v", *got.LockedBy)
	}

	// And it is leasable again — proving a crashed worker's job is re-runnable.
	reLeased, _ := st.Lease(ctx, q, "new-worker", 1, 30*time.Second)
	if len(reLeased) != 1 {
		t.Fatalf("expected reclaimed job to be re-leasable, got %d", len(reLeased))
	}
	if reLeased[0].Attempts != 2 {
		t.Fatalf("expected attempts=2 after redelivery, got %d", reLeased[0].Attempts)
	}
}
