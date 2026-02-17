package testutil

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/muhammadchandra19/consensus-kv/raft"
	"github.com/muhammadchandra19/consensus-kv/raft/types"
)

// Default timeouts for testing — faster than production.
const (
	TestElectionTimeoutMin = 150 * time.Millisecond
	TestElectionTimeoutMax = 300 * time.Millisecond
	TestHeartbeatInterval  = 50 * time.Millisecond
)

// MockStateMachine records all applied entries for test verification.
type MockStateMachine struct {
	mu      sync.Mutex
	entries []types.CommitEntry
	data    []byte // snapshot data
}

func (m *MockStateMachine) Apply(entry types.CommitEntry) {
	if entry.Command == nil {
		return // no-op - skip
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = append(m.entries, entry)
}

func (m *MockStateMachine) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return json.Marshal(m.entries)
}

func (m *MockStateMachine) Restore(data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(data) == 0 {
		m.entries = nil
		return nil
	}

	var entries []types.CommitEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return err
	}
	m.entries = entries
	return nil
}

// Entries returns a copy of all applied entries.
func (m *MockStateMachine) Entries() []types.CommitEntry {
	m.mu.Lock()
	defer m.mu.Unlock()

	cp := make([]types.CommitEntry, len(m.entries))
	copy(cp, m.entries)
	return cp
}

// TestCluster manages a group of Raft nodes for testing.
type TestCluster struct {
	Nodes         []*raft.Node
	Transport     *raft.InMemoryTransport
	Storages      []*raft.InMemoryStorage
	StateMachines []*MockStateMachine
	IDs           []types.ServerID
}

// NewTestCluster creates an n-node cluster wired together with
// in-memory storage and transport. Nodes are not started — call Start().
func NewTestCluster(n int) *TestCluster {
	transport := raft.NewInMemoryTransport()

	ids := make([]types.ServerID, n)
	for i := range ids {
		ids[i] = types.ServerID(i + 1) // 1-indexed IDs
	}

	nodes := make([]*raft.Node, n)
	storages := make([]*raft.InMemoryStorage, n)
	stateMachines := make([]*MockStateMachine, n)

	for i := 0; i < n; i++ {
		storages[i] = raft.NewInMemoryStorage()
		stateMachines[i] = &MockStateMachine{}

		config := types.Config{
			ID:                 ids[i],
			Peers:              ids,
			ElectionTimeoutMin: TestElectionTimeoutMin,
			ElectionTimeoutMax: TestElectionTimeoutMax,
			HeartbeatInterval:  TestHeartbeatInterval,
			Storage:            storages[i],
			Transport:          transport,
			StateMachine:       stateMachines[i],
		}

		nodes[i] = raft.NewRaftNode(config)
	}

	return &TestCluster{
		Nodes:         nodes,
		Transport:     transport,
		Storages:      storages,
		StateMachines: stateMachines,
		IDs:           ids,
	}
}

// Start starts all nodes in the cluster.
func (tc *TestCluster) Start() error {
	for _, node := range tc.Nodes {
		if err := node.Start(); err != nil {
			return err
		}
	}
	return nil
}

// Stop stops all nodes in the cluster.
func (tc *TestCluster) Stop() {
	for _, node := range tc.Nodes {
		node.Stop()
	}
}

// Leader returns the first node that reports itself as Leader,
// polling up to timeout. Returns nil if no leader is found.
func (tc *TestCluster) Leader(timeout time.Duration) *raft.Node {
	deadline := time.After(timeout)
	for {
		select {
		case <-deadline:
			return nil
		default:
			for _, node := range tc.Nodes {
				if node.State() == types.Leader {
					return node
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// LeaderID returns the ServerID of the current leader, or 0 if none found.
func (tc *TestCluster) LeaderID(timeout time.Duration) types.ServerID {
	leader := tc.Leader(timeout)
	if leader == nil {
		return 0
	}
	if id := leader.LeaderID(); id != nil {
		return *id
	}
	return 0
}

// Disconnect isolates a node from all other nodes.
func (tc *TestCluster) Disconnect(id types.ServerID) {
	tc.Transport.Isolate(id)
}

// Reconnect restores a node's connections to all other nodes.
func (tc *TestCluster) Reconnect(id types.ServerID) {
	for _, peer := range tc.IDs {
		if peer != id {
			tc.Transport.Reconnect(id, peer)
		}
	}
}

// NodeByID returns the node with the given ServerID, or nil.
func (tc *TestCluster) NodeByID(id types.ServerID) *raft.Node {
	for i, nid := range tc.IDs {
		if nid == id {
			return tc.Nodes[i]
		}
	}
	return nil
}

// StorageByID returns the storage for the given ServerID.
func (tc *TestCluster) StorageByID(id types.ServerID) *raft.InMemoryStorage {
	for i, nid := range tc.IDs {
		if nid == id {
			return tc.Storages[i]
		}
	}
	return nil
}

// StateMachineByID returns the mock state machine for the given ServerID.
func (tc *TestCluster) StateMachineByID(id types.ServerID) *MockStateMachine {
	for i, nid := range tc.IDs {
		if nid == id {
			return tc.StateMachines[i]
		}
	}
	return nil
}

// AppliedEntries returns all entries applied by the node with the given ID.
func (tc *TestCluster) AppliedEntries(id types.ServerID) []types.CommitEntry {
	sm := tc.StateMachineByID(id)
	if sm == nil {
		return nil
	}
	return sm.Entries()
}
