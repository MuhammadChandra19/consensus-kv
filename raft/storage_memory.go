package raft

import (
	"sync"

	"github.com/muhammadchandra19/consensus-kv/raft/types"
)

// InMemoryStorage implements types.Storage by holding state in memory.
// Useful for testing — no disk I/O involved.
type InMemoryStorage struct {
	mu sync.Mutex

	currentTerm types.Term
	votedFor    *types.ServerID
	log         types.LogEntries

	snapshot *types.Snapshot
}

// NewInMemoryStorage creates a new in-memory storage with default initial state.
func NewInMemoryStorage() *InMemoryStorage {
	return &InMemoryStorage{
		log: types.NewLogEntries(0, 0),
	}
}

// SaveState in memory
func (s *InMemoryStorage) SaveState(currentTerm types.Term, votedFor *types.ServerID, log types.LogEntries) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.currentTerm = currentTerm

	if votedFor != nil {
		id := *votedFor
		s.votedFor = &id
	} else {
		s.votedFor = nil
	}

	// Deep copy the log to avoid shared slice mutations.
	s.log = make(types.LogEntries, len(log))
	copy(s.log, log)

	return nil
}

// LoadState loading in memory state
func (s *InMemoryStorage) LoadState() (types.Term, *types.ServerID, types.LogEntries, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var votedFor *types.ServerID
	if s.votedFor != nil {
		id := *s.votedFor
		votedFor = &id
	}

	// Deep copy the log so the caller gets an independent slice.
	log := make(types.LogEntries, len(s.log))
	copy(log, s.log)

	return s.currentTerm, votedFor, log, nil
}

// SaveSnapshot save in memory
func (s *InMemoryStorage) SaveSnapshot(snapshot types.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data := make([]byte, len(snapshot.Data))
	copy(data, snapshot.Data)

	s.snapshot = &types.Snapshot{
		LastIncludedIndex: snapshot.LastIncludedIndex,
		LastIncludedTerm:  snapshot.LastIncludedTerm,
		Data:              data,
	}

	return nil
}

// LoadSnapshot load from memory
func (s *InMemoryStorage) LoadSnapshot() (*types.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.snapshot == nil {
		return nil, nil
	}

	data := make([]byte, len(s.snapshot.Data))
	copy(data, s.snapshot.Data)

	return &types.Snapshot{
		LastIncludedIndex: s.snapshot.LastIncludedIndex,
		LastIncludedTerm:  s.snapshot.LastIncludedTerm,
		Data:              data,
	}, nil
}
