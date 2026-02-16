package types

// StateMachine is the application state machine that consumes committed log entries.
type StateMachine interface {
	// Apply applies a committed entry to the state machine.
	// Called in log order. Must be deterministic.
	Apply(entry CommitEntry)

	// Snapshot returns a serialized snapshot of the current state machine state.
	Snapshot() ([]byte, error)

	// Restore replaces the state machine state with the given snapshot data.
	Restore(data []byte) error
}

// CommitEntry is a committed log entry delivered to the state machine.
type CommitEntry struct {
	// Index is the log index of this entry.
	Index uint64

	// Term is the term when this entry was created.
	Term Term

	// Command is the state machine command.
	Command []byte
}

// Snapshot represents a compacted state of the state machine.
type Snapshot struct {
	// LastIncludedIndex is the index of the last log entry included in the snapshot.
	LastIncludedIndex uint64

	// LastIncludedTerm is the term of the last log entry included in the snapshot.
	LastIncludedTerm Term

	// Data is the serialized state machine state.
	Data []byte
}
