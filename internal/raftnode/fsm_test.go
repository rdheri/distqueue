package raftnode

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/hashicorp/raft"

	"github.com/distqueue/distqueue/internal/model"
)

// applyCmd is a helper that marshals a command the way the Raft log would and
// feeds it through FSM.Apply, failing the test if Apply returns an error.
func applyCmd(t *testing.T, f *FSM, cmd model.Command) {
	t.Helper()
	data, err := json.Marshal(cmd)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	if res := f.Apply(&raft.Log{Data: data}); res != nil {
		if err, ok := res.(error); ok {
			t.Fatalf("Apply(%s) returned error: %v", cmd.Type, err)
		}
	}
}

func TestFSMApplyUpdateStats(t *testing.T) {
	f := NewFSM(0)
	applyCmd(t, f, model.Command{
		Type:  model.CmdUpdateStats,
		Stats: &model.Stats{Pending: 7, Leased: 3, Dead: 1},
	})
	got := f.GetStats()
	if got.Pending != 7 || got.Leased != 3 || got.Dead != 1 {
		t.Fatalf("stats not applied: %+v", got)
	}
}

func TestFSMApplyRecordSweepAccumulates(t *testing.T) {
	f := NewFSM(0)
	applyCmd(t, f, model.Command{Type: model.CmdRecordSweep, Requeued: 5})
	applyCmd(t, f, model.Command{Type: model.CmdRecordSweep, Requeued: 4})
	if total := f.RequeuedTotal(); total != 9 {
		t.Fatalf("expected cumulative requeued 9, got %d", total)
	}
}

func TestFSMApplySetBackpressure(t *testing.T) {
	f := NewFSM(0)
	if _, enabled := f.Backpressure(); enabled {
		t.Fatal("backpressure should start disabled when seeded with 0")
	}
	applyCmd(t, f, model.Command{
		Type:                 model.CmdSetBackpressure,
		BackpressureMaxDepth: 500,
		BackpressureEnabled:  true,
	})
	maxDepth, enabled := f.Backpressure()
	if !enabled || maxDepth != 500 {
		t.Fatalf("backpressure not applied: maxDepth=%d enabled=%v", maxDepth, enabled)
	}
}

func TestFSMApplyUnknownCommandIsErrorNotPanic(t *testing.T) {
	f := NewFSM(0)
	data, _ := json.Marshal(model.Command{Type: "bogus"})
	res := f.Apply(&raft.Log{Data: data})
	if _, ok := res.(error); !ok {
		t.Fatalf("expected unknown command to yield an error result, got %v", res)
	}
}

// memSink is an in-memory raft.SnapshotSink for exercising Persist/Restore.
type memSink struct {
	bytes.Buffer
	cancelled bool
}

func (m *memSink) ID() string    { return "test-snapshot" }
func (m *memSink) Cancel() error { m.cancelled = true; return nil }
func (m *memSink) Close() error  { return nil }

func TestFSMSnapshotRestoreRoundTrip(t *testing.T) {
	src := NewFSM(1000)
	applyCmd(t, src, model.Command{Type: model.CmdUpdateStats, Stats: &model.Stats{Pending: 42, Leased: 8, Dead: 2}})
	applyCmd(t, src, model.Command{Type: model.CmdRecordSweep, Requeued: 11})

	snap, err := src.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	sink := &memSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatalf("persist: %v", err)
	}

	dst := NewFSM(0)
	if err := dst.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatalf("restore: %v", err)
	}

	if got := dst.GetStats(); got.Pending != 42 || got.Leased != 8 || got.Dead != 2 {
		t.Fatalf("restored stats mismatch: %+v", got)
	}
	if dst.RequeuedTotal() != 11 {
		t.Fatalf("restored requeued mismatch: %d", dst.RequeuedTotal())
	}
	if maxDepth, enabled := dst.Backpressure(); maxDepth != 1000 || !enabled {
		t.Fatalf("restored backpressure mismatch: maxDepth=%d enabled=%v", maxDepth, enabled)
	}
}
