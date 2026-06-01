// Package raftnode wires hashicorp/raft into DistQueue.
//
// WHY RAFT IS HERE (the interview answer):
// Postgres already gives us durable jobs and a race-free dequeue (SELECT ...
// FOR UPDATE SKIP LOCKED). So why add Raft at all? Because some work must run
// on EXACTLY ONE coordinator at a time:
//
//   - the visibility-timeout SWEEPER (reclaim crashed workers' jobs)
//   - periodic stats publication / backpressure recomputation
//
// If all three coordinators ran those loops we'd get redundant sweeps and racy
// accounting. We need a single, fault-tolerant "who is in charge" decision that
// survives a node dying and never elects two leaders during a partition. That
// is exactly what Raft provides: leader election backed by a majority quorum.
// We use hashicorp/raft (battle-tested) rather than hand-rolling consensus.
//
// The replicated FSM additionally carries small operational state so failover
// is warm and observability is consistent across replicas. Durability of jobs
// NEVER depends on Raft — it is purely a coordination layer over Postgres.
package raftnode

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"encoding/json"

	"github.com/distqueue/distqueue/internal/config"
	"github.com/distqueue/distqueue/internal/model"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// Node bundles a raft.Raft instance with its FSM and lifecycle helpers.
type Node struct {
	Raft *raft.Raft
	FSM  *FSM
	id   string
}

// New constructs and starts a Raft node. On a brand-new cluster, the node
// configured with RaftBootstrap=true seeds the initial membership from
// RaftPeers; the others join via that configuration. If on-disk state already
// exists (a restart), we never re-bootstrap — membership is recovered from the
// persisted Raft log.
func New(cfg *config.Coordinator) (*Node, error) {
	if err := os.MkdirAll(cfg.RaftDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir raft dir: %w", err)
	}

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	// Snapshot thresholds kept low because our FSM is tiny; frequent small
	// snapshots keep the on-disk log compact without measurable cost.
	rc.SnapshotInterval = 30 * time.Second
	rc.SnapshotThreshold = 256

	fsm := NewFSM(cfg.BackpressureMaxDepth)

	// BoltDB-backed log + stable stores: these persist the Raft log and term/vote
	// metadata so a restarted node rejoins with its durable state intact.
	logStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.RaftDir, "raft-log.bolt"))
	if err != nil {
		return nil, fmt.Errorf("bolt log store: %w", err)
	}
	stableStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.RaftDir, "raft-stable.bolt"))
	if err != nil {
		return nil, fmt.Errorf("bolt stable store: %w", err)
	}
	// File snapshot store keeps the 2 most recent snapshots.
	snapStore, err := raft.NewFileSnapshotStore(cfg.RaftDir, 2, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("snapshot store: %w", err)
	}

	// Raft transport.
	//
	// IMPORTANT (Docker / restart stability): the address we ADVERTISE is what
	// gets written into the replicated Raft configuration, persisted in BoltDB,
	// and reported by LeaderWithID() (our /cluster endpoint surfaces it, and the
	// chaos script parses it to find the leader container). We want that to be
	// the stable DNS name (e.g. "coord1:9080"), NOT a resolved IP: a container
	// restart can reassign the IP, and a persisted IP would leave peers dialing
	// a stale address.
	//
	// raft.NewTCPTransport cannot do this — it type-asserts the advertise
	// address to a concrete *net.TCPAddr, so a hostname-bearing net.Addr is
	// rejected with "local address is not a TCP address". We therefore bind a
	// plain TCP listener on the port and hand raft.NewNetworkTransport a small
	// custom StreamLayer whose Addr() returns the host:port string verbatim;
	// peers are dialed by their configured host:port and DNS resolves fresh on
	// every dial, so container IP churn is transparent. On a single-host local
	// run the advertised value is just "127.0.0.1:9080" and behaves identically.
	_, port, err := net.SplitHostPort(cfg.RaftAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid raft addr %q: %w", cfg.RaftAddr, err)
	}
	listener, err := net.Listen("tcp", net.JoinHostPort("", port))
	if err != nil {
		return nil, fmt.Errorf("raft listen on %q: %w", cfg.RaftAddr, err)
	}
	stream := &tcpStreamLayer{
		advertise: staticAddr{network: "tcp", addr: cfg.RaftAddr},
		listener:  listener,
	}
	transport := raft.NewNetworkTransport(stream, 3, 10*time.Second, os.Stderr)

	r, err := raft.NewRaft(rc, fsm, logStore, stableStore, snapStore, transport)
	if err != nil {
		return nil, fmt.Errorf("new raft: %w", err)
	}

	// Bootstrap only if (a) we're the designated bootstrapper AND (b) there is
	// no existing state. HasExistingState guards against re-bootstrapping a
	// restarted cluster, which would be catastrophic (it would create a second
	// disjoint cluster of one).
	if cfg.RaftBootstrap {
		hasState, err := raft.HasExistingState(logStore, stableStore, snapStore)
		if err != nil {
			return nil, fmt.Errorf("check existing state: %w", err)
		}
		if !hasState {
			servers := []raft.Server{{ID: rc.LocalID, Address: transport.LocalAddr()}}
			for _, p := range cfg.RaftPeers {
				if p.ID == cfg.NodeID {
					continue // already added with the transport's local addr
				}
				servers = append(servers, raft.Server{
					ID:      raft.ServerID(p.ID),
					Address: raft.ServerAddress(p.Address),
				})
			}
			f := r.BootstrapCluster(raft.Configuration{Servers: servers})
			if err := f.Error(); err != nil {
				return nil, fmt.Errorf("bootstrap cluster: %w", err)
			}
		}
	}

	return &Node{Raft: r, FSM: fsm, id: cfg.NodeID}, nil
}

// IsLeader reports whether this node currently holds leadership.
func (n *Node) IsLeader() bool { return n.Raft.State() == raft.Leader }

// LeaderAddress returns the current leader's Raft address (may be empty during
// an election).
func (n *Node) LeaderAddress() string {
	addr, _ := n.Raft.LeaderWithID()
	return string(addr)
}

// Apply serializes a command and proposes it to the Raft log. It must be called
// on the leader; followers get ErrNotLeader, which callers treat as "not my
// job" rather than an error to surface to users.
func (n *Node) Apply(cmd model.Command, timeout time.Duration) error {
	b, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("marshal command: %w", err)
	}
	f := n.Raft.Apply(b, timeout)
	if err := f.Error(); err != nil {
		return err
	}
	// Apply's response is the FSM.Apply return value; surface FSM-level errors.
	if resp := f.Response(); resp != nil {
		if e, ok := resp.(error); ok {
			return e
		}
	}
	return nil
}

// Servers returns the current cluster membership for observability.
func (n *Node) Servers() ([]raft.Server, error) {
	f := n.Raft.GetConfiguration()
	if err := f.Error(); err != nil {
		return nil, err
	}
	return f.Configuration().Servers, nil
}

// Stats returns raw raft stats (term, last log index, etc.) for /cluster.
func (n *Node) Stats() map[string]string { return n.Raft.Stats() }

// Shutdown transfers leadership away (best-effort) then stops Raft. Transferring
// leadership first means a graceful coordinator restart triggers an immediate,
// clean election instead of waiting for a heartbeat-timeout-driven one.
func (n *Node) Shutdown() error {
	if n.IsLeader() {
		// LeadershipTransfer hands off to a healthy follower; ignore errors
		// (e.g., no eligible follower) and fall through to a hard shutdown.
		_ = n.Raft.LeadershipTransfer().Error()
	}
	return n.Raft.Shutdown().Error()
}

// staticAddr is a net.Addr whose String() returns a fixed host:port. We hand it
// to the Raft TCP transport as the advertise address so the value recorded in
// the cluster configuration is a stable DNS name (e.g. "coord2:9080") rather
// than a resolved IP that can change when a container is recreated.
type staticAddr struct {
	network string
	addr    string
}

func (a staticAddr) Network() string { return a.network }
func (a staticAddr) String() string  { return a.addr }

// tcpStreamLayer is a raft.StreamLayer backed by a plain TCP listener. We use it
// with raft.NewNetworkTransport (rather than raft.NewTCPTransport) precisely
// because NewNetworkTransport does NOT require Addr() to be a *net.TCPAddr — it
// takes whatever net.Addr we return. That lets us advertise a stable hostname
// (see New) while still dialing peers over ordinary TCP, resolving their
// host:port via DNS on every dial so container IP churn is transparent.
type tcpStreamLayer struct {
	advertise net.Addr
	listener  net.Listener
}

func (s *tcpStreamLayer) Accept() (net.Conn, error) { return s.listener.Accept() }
func (s *tcpStreamLayer) Close() error              { return s.listener.Close() }
func (s *tcpStreamLayer) Addr() net.Addr            { return s.advertise }
func (s *tcpStreamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(address), timeout)
}
