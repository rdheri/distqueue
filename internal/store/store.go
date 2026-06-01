// Package store is the Postgres data layer. It owns every SQL statement so the
// queue's correctness-critical invariants (atomic dequeue, lease fencing,
// idempotent enqueue) live in one auditable place.
package store

import (
	"context"
	"embed"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// migrationFiles embeds the SQL so the binary is self-contained — no separate
// migrate tool or copying SQL into the image at the right path.
//
//go:embed migrations/*.sql
var migrationFiles embed.FS

// Store wraps a pgx connection pool. pgxpool is safe for concurrent use, so a
// single Store is shared across all HTTP handlers and background loops.
type Store struct {
	pool *pgxpool.Pool
}

// New opens a pooled connection and verifies connectivity with a ping. It
// retries because in docker-compose the app frequently starts a beat before
// Postgres finishes its first-boot initdb, even with depends_on healthchecks.
func New(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	// A modest pool: enough for API concurrency + background loops without
	// overwhelming a single Postgres. Tune MaxConns for your hardware.
	cfg.MaxConns = 20
	cfg.MinConns = 2
	cfg.MaxConnIdleTime = 5 * time.Minute

	var pool *pgxpool.Pool
	var lastErr error
	for attempt := 0; attempt < 30; attempt++ {
		pool, err = pgxpool.NewWithConfig(ctx, cfg)
		if err == nil {
			if err = pool.Ping(ctx); err == nil {
				return &Store{pool: pool}, nil
			}
			pool.Close()
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil, fmt.Errorf("connect postgres after retries: %w", lastErr)
}

// Close releases the pool.
func (s *Store) Close() { s.pool.Close() }

// Pool exposes the underlying pool for the demo worker Handler, which needs to
// write its own application side-effect rows. Production queue logic should go
// through Store methods, not this.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// migrationAdvisoryLock is an arbitrary, application-chosen key (the ASCII
// bytes "dist") for a Postgres session-level advisory lock. Every replica uses
// the same key, so on first boot only ONE coordinator runs migrations at a
// time; the others block on the lock, then find each migration already applied
// and skip it. Without this, three replicas racing a fresh database collide on
// CREATE TYPE/TABLE and on the schema_migrations PRIMARY KEY, and the losers
// crash with a duplicate-key error — taking the whole cluster down on startup.
const migrationAdvisoryLock int64 = 0x64697374 // "dist"

// Migrate applies any embedded migrations not yet recorded in schema_migrations,
// inside a transaction per migration. This is a deliberately tiny migrator: the
// project should not pull in a migration framework just to run a couple files.
//
// Concurrency: migrations are serialized across replicas by a session-level
// advisory lock held on a dedicated connection for the duration of Migrate, so
// the three coordinators can safely call this simultaneously on first boot.
func (s *Store) Migrate(ctx context.Context) error {
	// Hold the advisory lock on a single dedicated connection. pg_advisory_lock
	// is session-scoped, so it must be acquired and released on the same
	// connection — hence Acquire rather than going through the pool.
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire migration conn: %w", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationAdvisoryLock); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	// Release on a fresh context so the unlock still runs if ctx was cancelled.
	// Released connections are reused by the pool, so an unreleased session lock
	// would leak onto a live connection — explicit unlock is required.
	defer func() { _, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationAdvisoryLock) }()

	if _, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	entries, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		return fmt.Errorf("read migrations dir: %w", err)
	}
	// Apply only *.up.sql, in lexicographic (== version) order.
	var ups []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".up.sql") {
			ups = append(ups, e.Name())
		}
	}
	sort.Strings(ups)

	for _, name := range ups {
		version := strings.TrimSuffix(name, ".up.sql")
		var exists bool
		if err := s.pool.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)`, version,
		).Scan(&exists); err != nil {
			return fmt.Errorf("check migration %s: %w", version, err)
		}
		if exists {
			continue
		}
		sqlBytes, err := migrationFiles.ReadFile("migrations/" + name)
		if err != nil {
			return fmt.Errorf("read %s: %w", name, err)
		}
		// One transaction per migration: either the whole file lands and we
		// record the version, or nothing does.
		err = s.withTx(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES($1)`, version)
			return err
		})
		if err != nil {
			return fmt.Errorf("apply migration %s: %w", version, err)
		}
	}
	return nil
}

// withTx runs fn inside a transaction, committing on nil error and rolling back
// otherwise. The deferred rollback after a commit is a harmless no-op in pgx.
func (s *Store) withTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op if already committed
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}