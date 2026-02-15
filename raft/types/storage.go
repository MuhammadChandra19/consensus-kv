package types

// Storage provides durable persistence for Raft state.
type Storage interface {
	// SaveState atomically persists currentTerm, votedFor, and the full log.
	// This must be called before responding to any RPC.
	SaveState(currentTerm Term, votedFor *ServerID, log LogEntries) error

	// LoadState restores the persisted state. Returns the last saved values.
	// If no state has been saved, returns term=0, votedFor=nil, log with only the sentinel.
	LoadState() (currentTerm Term, votedFor *ServerID, log LogEntries, err error)

	// SaveSnapshot persists a snapshot to stable storage.
	SaveSnapshot(snapshot Snapshot) error

	// LoadSnapshot loads the most recent snapshot. Returns nil if none exists.
	LoadSnapshot() (*Snapshot, error)
}
