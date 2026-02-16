package raft

import (
	"fmt"
	"sync"

	"github.com/muhammadchandra19/consensus-kv/raft/types"
)

// connKey represents a directional connection between two nodes.
type connKey struct {
	from, to types.ServerID
}

// InMemoryTransport implements types.Transport by routing RPCs directly
// between registered handlers in the same process. Supports simulating
// network partitions and disconnections for testing.
type InMemoryTransport struct {
	mu           sync.RWMutex
	handlers     map[types.ServerID]types.RPCHandler
	disconnected map[connKey]bool
}

// NewInMemoryTransport creates a new in-memory transport.
func NewInMemoryTransport() *InMemoryTransport {
	return &InMemoryTransport{
		handlers:     make(map[types.ServerID]types.RPCHandler),
		disconnected: make(map[connKey]bool),
	}
}

// Register add handler to memory
func (t *InMemoryTransport) Register(id types.ServerID, handler types.RPCHandler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handlers[id] = handler
}

// SendRequestVote sending request vote
func (t *InMemoryTransport) SendRequestVote(target types.ServerID, args types.RequestVoteArgs) (types.RequestVoteReply, error) {
	handler, err := t.getHandler(args.CandidateID, target)
	if err != nil {
		return types.RequestVoteReply{}, err
	}
	return handler.HandleRequestVote(args), nil
}

// SendAppendEntries send request to append entries
func (t *InMemoryTransport) SendAppendEntries(target types.ServerID, args types.AppendEntriesArgs) (types.AppendEntriesReply, error) {
	handler, err := t.getHandler(args.LeaderID, target)
	if err != nil {
		return types.AppendEntriesReply{}, err
	}
	return handler.HandleAppendEntries(args), nil
}

// SendInstallSnapshot send request to install snapshot
func (t *InMemoryTransport) SendInstallSnapshot(target types.ServerID, args types.InstallSnapshotArgs) (types.InstallSnapshotReply, error) {
	handler, err := t.getHandler(args.LeaderID, target)
	if err != nil {
		return types.InstallSnapshotReply{}, err
	}
	return handler.HandleInstallSnapshot(args), nil
}

// getHandler looks up the target's handler and checks connectivity.
func (t *InMemoryTransport) getHandler(from, to types.ServerID) (types.RPCHandler, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if t.disconnected[connKey{from, to}] {
		return nil, fmt.Errorf("transport: %d -> %d is disconnected", from, to)
	}

	handler, ok := t.handlers[to]
	if !ok {
		return nil, fmt.Errorf("transport: node %d not registered", to)
	}

	return handler, nil
}

// --- Test helpers (not part of Transport interface) ---

// Disconnect breaks the connection between two nodes in both directions.
func (t *InMemoryTransport) Disconnect(a, b types.ServerID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.disconnected[connKey{a, b}] = true
	t.disconnected[connKey{b, a}] = true
}

// Reconnect restores the connection between two nodes in both directions.
func (t *InMemoryTransport) Reconnect(a, b types.ServerID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.disconnected, connKey{a, b})
	delete(t.disconnected, connKey{b, a})
}

// Isolate disconnects a node from all other registered nodes.
func (t *InMemoryTransport) Isolate(id types.ServerID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for peer := range t.handlers {
		if peer != id {
			t.disconnected[connKey{id, peer}] = true
			t.disconnected[connKey{peer, id}] = true
		}
	}
}

// Heal removes all disconnections, restoring full connectivity.
func (t *InMemoryTransport) Heal() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.disconnected = make(map[connKey]bool)
}
