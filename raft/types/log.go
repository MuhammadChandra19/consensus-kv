package types

// LogEntry represents a single entry in the Raft log.
type LogEntry struct {
	// Index is the position of this entry in the log (1-indexed).
	Index uint64

	// Term is the term when this entry was created by the leader.
	Term Term

	// Command is the state machine command. nil for the sentinel entry at index 0.
	Command []byte
}
