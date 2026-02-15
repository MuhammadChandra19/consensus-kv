package types

// LogEntry represents a single entry in the Raft log.
type LogEntry struct {
	// Index is the position of this entry in the log (1-indexed).
	Index uint64

	// Term is the term when this entry was created by the leader.
	Term Term

	// Command is the state machine command.
	// nil for the sentinel entry at the snapshot boundary.
	Command []byte
}

// LogEntries is a snapshot-aware Raft log.
//
// Invariant:
//
//   - ln[0] is ALWAYS the sentinel entry.
//   - ln[0].Index == snapshotIndex
//   - ln[0].Term  == snapshotTerm
//   - Real log entries begin at snapshotIndex + 1
//   - len(ln) >= 1 at all times
//
// All Raft index math must go through this abstraction.
// No external code should perform offset calculations.
type LogEntries []LogEntry

// ----------------------
// Constructor
// ----------------------

// NewLogEntries initializes a new log with a sentinel entry.
//
// snapshotIndex and snapshotTerm represent the last included
// entry in the latest snapshot.
func NewLogEntries(snapshotIndex uint64, snapshotTerm Term) LogEntries {
	return LogEntries{
		{
			Index: snapshotIndex,
			Term:  snapshotTerm,
		},
	}
}

// ----------------------
// Basic Accessors
// ----------------------

// BaseIndex returns the snapshot index (sentinel index).
func (ln LogEntries) BaseIndex() uint64 {
	return ln[0].Index
}

// BaseTerm returns the snapshot term (sentinel term).
func (ln LogEntries) BaseTerm() Term {
	return ln[0].Term
}

// LastIndex returns the index of the last log entry.
//
// If only the sentinel exists, this returns BaseIndex().
func (ln LogEntries) LastIndex() uint64 {
	return ln[len(ln)-1].Index
}

// LastTerm returns the term of the last log entry.
//
// If only the sentinel exists, this returns BaseTerm().
func (ln LogEntries) LastTerm() Term {
	return ln[len(ln)-1].Term
}

// Len returns the number of actual log entries,
// excluding the sentinel.
func (ln LogEntries) Len() int {
	return len(ln) - 1
}

// ----------------------
// Index Helpers
// ----------------------

// offset converts a Raft index into a slice offset.
//
// It assumes the index is within range.
// Callers must validate using Contains().
func (ln LogEntries) offset(index uint64) int {
	return int(index - ln.BaseIndex())
}

// Contains returns true if the given Raft index exists
// in this log (including the sentinel).
func (ln LogEntries) Contains(index uint64) bool {
	return index >= ln.BaseIndex() && index <= ln.LastIndex()
}

// ----------------------
// Entry Access
// ----------------------

// At returns the log entry at the given Raft index.
//
// Returns (zero, false) if the index is out of range.
//
// This method is safe and will not panic.
func (ln LogEntries) At(index uint64) (LogEntry, bool) {
	if !ln.Contains(index) {
		return LogEntry{}, false
	}
	return ln[ln.offset(index)], true
}

// TermAt returns the term at a given Raft index.
//
// Returns (zero, false) if the index is out of range.
func (ln LogEntries) TermAt(index uint64) (Term, bool) {
	if !ln.Contains(index) {
		var zero Term
		return zero, false
	}
	return ln[ln.offset(index)].Term, true
}

// ----------------------
// Mutations
// ----------------------

// Append appends new entries to the log.
//
// Entries must already have correct Index values.
// No validation is performed here.
func (ln *LogEntries) Append(entries ...LogEntry) {
	*ln = append(*ln, entries...)
}

// TruncateFrom removes all entries starting from the given
// Raft index (inclusive).
//
// Example:
//
//	TruncateFrom(5) removes entries at index 5 and above.
//
// If index <= BaseIndex(), this indicates a serious
// logic error in Raft state management and will panic.
func (ln *LogEntries) TruncateFrom(index uint64) {
	if index <= ln.BaseIndex() {
		panic("truncate below base index")
	}

	if index > ln.LastIndex() {
		return
	}

	*ln = (*ln)[:ln.offset(index)]
}

// ----------------------
// Slicing
// ----------------------

// Slice returns entries in the half-open range [lo, hi).
//
// lo and hi are Raft indexes.
// The sentinel (BaseIndex) cannot be included.
//
// Returns nil if:
//   - lo <= BaseIndex()
//   - lo > hi
//   - hi is out of range
//
// This method never panics.
func (ln LogEntries) Slice(lo, hi uint64) []LogEntry {
	if lo <= ln.BaseIndex() {
		return nil
	}
	if lo > hi {
		return nil
	}
	if hi > ln.LastIndex()+1 {
		return nil
	}

	return ln[ln.offset(lo):ln.offset(hi)]
}

// EntriesFrom returns all entries starting from index (inclusive).
//
// The sentinel cannot be included.
// Returns nil if index is invalid.
func (ln LogEntries) EntriesFrom(index uint64) []LogEntry {
	if index <= ln.BaseIndex() {
		return nil
	}
	if !ln.Contains(index) {
		return nil
	}
	return ln[ln.offset(index):]
}

// ----------------------
// Snapshot Handling
// ----------------------

// InstallSnapshot installs a snapshot at snapshotIndex.
//
// Behavior:
//
//  1. If snapshotIndex < BaseIndex():
//     The snapshot is stale and ignored.
//
//  2. If snapshotIndex >= LastIndex():
//     The entire log is replaced with only the sentinel.
//
//  3. Otherwise:
//     Entries after snapshotIndex are preserved.
//
// After installation:
//
//   - ln[0] becomes the new sentinel
//   - ln[0].Index == snapshotIndex
//   - ln[0].Term  == snapshotTerm
func (ln *LogEntries) InstallSnapshot(snapshotIndex uint64, snapshotTerm Term) {
	// Ignore stale snapshot
	if snapshotIndex < ln.BaseIndex() {
		return
	}

	newLog := LogEntries{
		{
			Index: snapshotIndex,
			Term:  snapshotTerm,
		},
	}

	// Snapshot fully replaces current log
	if snapshotIndex >= ln.LastIndex() {
		*ln = newLog
		return
	}

	// Preserve entries after snapshotIndex
	offset := ln.offset(snapshotIndex + 1)
	newLog = append(newLog, (*ln)[offset:]...)

	*ln = newLog
}
