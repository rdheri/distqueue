package raftnode

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/distqueue/distqueue/internal/model"
	"github.com/hashicorp/raft"
)

// FSM is the Raft finite state machine. Read the package doc on Node for why
// Raft is NOT the job durability layer. The FSM holds CLUSTER-WIDE OPERATIONAL
// STATE that we want replicated and consistent across all three coordinators:
//
//   - the latest authoritative queue stats (so any replica serves the same
//     numbers, and a new leader starts warm)
//   - backpressure configuration (a runtime change survives leader failover)
//   - sweeper accounting (total leases reclaimed cluster-lifetime)
//
// Every field here is reconstructable from Postgres, so losing the Raft state
// never loses a job — it just means the next leader recomputes stats on its
// first StatsInterval tick.
type FSM struct {
	mu sync.RWMutex

	// Stats is the last snapshot the leader published via CmdUpdateStats.
	Stats model.Stats `json:"stats"`
	// TotalRequeued accumulates jobs reclaimed by the visibility-timeout sweeper.
	TotalRequeued int64 `json:"total_requeued"`
	// Backpressure config, replicated so it is consistent and durable across
	// leader changes.
	BackpressureMaxDepth int64 `json:"backpressure_max_depth"`
	BackpressureEnabled  bool  `json:"backpressure_enabled"`
	// LastUpdated marks when the leader last published, useful for staleness.
	LastUpdated time.Time `json:"last_updated"`
}

// NewFSM constructs an FSM seeded with the initial backpressure config.
func NewFSM(maxDepth int64) *FSM {
	return &FSM{
		BackpressureMaxDepth: maxDepth,
		BackpressureEnabled:  maxDepth > 0,
	}
}

// Apply is invoked by Raft on the leader AND every follower for each committed
// log entry, in identical order. That determinism is what keeps replicas in
// sync: each node mutates its in-memory FSM the same way. We never do I/O here.
func (f *FSM) Apply(l *raft.Log) interface{} {
	var cmd model.Command
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		// A malformed entry must not panic a follower (that would crash the
		// node and shrink the quorum). Return the error as the apply result.
		return fmt.Errorf("fsm: unmarshal command: %w", err)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Type {
	case model.CmdUpdateStats:
		if cmd.Stats != nil {
			f.Stats = *cmd.Stats
			f.LastUpdated = time.Now().UTC()
		}
	case model.CmdRecordSweep:
		f.TotalRequeued += cmd.Requeued
	case model.CmdSetBackpressure:
		f.BackpressureMaxDepth = cmd.BackpressureMaxDepth
		f.BackpressureEnabled = cmd.BackpressureEnabled
	default:
		return fmt.Errorf("fsm: unknown command type %q", cmd.Type)
	}
	return nil
}

// Snapshot captures FSM state for Raft log compaction. Because our state is
// tiny and serializable, we just copy it under the lock and let Persist write
// JSON. Heavy FSMs would copy lazily; ours does not need to.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return &fsmSnapshot{
		Stats:                f.Stats,
		TotalRequeued:        f.TotalRequeued,
		BackpressureMaxDepth: f.BackpressureMaxDepth,
		BackpressureEnabled:  f.BackpressureEnabled,
		LastUpdated:          f.LastUpdated,
	}, nil
}

// Restore loads FSM state from a snapshot (e.g., a node catching up). It
// replaces all state, as required by the raft.FSM contract.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var snap fsmSnapshot
	if err := json.NewDecoder(rc).Decode(&snap); err != nil {
		return fmt.Errorf("fsm restore: %w", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Stats = snap.Stats
	f.TotalRequeued = snap.TotalRequeued
	f.BackpressureMaxDepth = snap.BackpressureMaxDepth
	f.BackpressureEnabled = snap.BackpressureEnabled
	f.LastUpdated = snap.LastUpdated
	return nil
}

// ---- read accessors used by the API/coordinator (lock-protected) ----

// GetStats returns the replicated stats snapshot.
func (f *FSM) GetStats() model.Stats {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.Stats
}

// Backpressure returns the replicated backpressure config.
func (f *FSM) Backpressure() (maxDepth int64, enabled bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.BackpressureMaxDepth, f.BackpressureEnabled
}

// RequeuedTotal returns the lifetime sweeper requeue count.
func (f *FSM) RequeuedTotal() int64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.TotalRequeued
}

// fsmSnapshot implements raft.FSMSnapshot. It holds a value copy of FSM state.
type fsmSnapshot struct {
	Stats                model.Stats `json:"stats"`
	TotalRequeued        int64       `json:"total_requeued"`
	BackpressureMaxDepth int64       `json:"backpressure_max_depth"`
	BackpressureEnabled  bool        `json:"backpressure_enabled"`
	LastUpdated          time.Time   `json:"last_updated"`
}

// Persist writes the snapshot to the sink as JSON, cancelling on error so Raft
// does not keep a half-written snapshot.
func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

// Release is a no-op; we hold no resources.
func (s *fsmSnapshot) Release() {}
