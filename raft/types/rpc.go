package types

// RequestVoteArgs is sent by candidates to gather votes.
type RequestVoteArgs struct {
	// Term is the candidate's current term.
	Term Term

	// CandidateID is the candidate requesting the vote.
	CandidateID ServerID

	// LastLogIndex is the index of the candidate's last log entry.
	LastLogIndex uint64

	// LastLogTerm is the term of the candidate's last log entry.
	LastLogTerm Term
}

// RequestVoteReply is the response to a RequestVote RPC.
type RequestVoteReply struct {
	// Term is the responder's current term, for the candidate to update itself.
	Term Term

	// VoteGranted is true if the responder voted for the candidate.
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader to replicate log entries and serve as heartbeats.
type AppendEntriesArgs struct {
	// Term is the leader's current term.
	Term Term

	// LeaderID so followers can redirect clients.
	LeaderID ServerID

	// PrevLogIndex is the index of the log entry immediately preceding the new entries.
	PrevLogIndex uint64

	// PrevLogTerm is the term of the entry at PrevLogIndex.
	PrevLogTerm Term

	// Entries are the log entries to replicate (empty for heartbeats).
	Entries []LogEntry

	// LeaderCommit is the leader's commitIndex.
	LeaderCommit uint64
}

// AppendEntriesReply is the response to an AppendEntries RPC.
type AppendEntriesReply struct {
	// Term is the responder's current term, for the leader to update itself.
	Term Term

	// Success is true if the follower's log matched PrevLogIndex/PrevLogTerm
	// and the entries were appended.
	Success bool

	// --- Optional conflict optimization fields ---
	// ConflictTerm is the term of the conflicting entry (0 if the follower's
	// log is too short). The leader can use this to skip back faster.
	// ConflictTerm Term

	// ConflictIndex is the first index of ConflictTerm in the follower's log,
	// or the follower's log length if the log is too short.
	// ConflictIndex uint64
}

// InstallSnapshotArgs is sent by the leader to followers that are too far behind.
type InstallSnapshotArgs struct {
	// Term is the leader's current term.
	Term Term

	// LeaderID so the follower knows who the leader is.
	LeaderID ServerID

	// LastIncludedIndex is the index of the last entry in the snapshot.
	LastIncludedIndex uint64

	// LastIncludedTerm is the term of the last entry in the snapshot.
	LastIncludedTerm Term

	// Data is the raw snapshot data (entire state machine state).
	Data []byte
}

// InstallSnapshotReply is the response to an InstallSnapshot RPC.
type InstallSnapshotReply struct {
	// Term is the responder's current term.
	Term Term
}
