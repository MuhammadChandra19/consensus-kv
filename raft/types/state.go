package types

import "errors"

// ErrNotLeader is returned by Submit() when the node is not the leader.
var ErrNotLeader = errors.New("raft: not the leader")

// ErrShutdown is returned when the node is shutting down.
var ErrShutdown = errors.New("raft: node is shut down")

// NodeState represents the current role of a Raft node.
type NodeState int

const (
	// Follower is a passive node that responds to RPCs from leaders and candidates.
	Follower NodeState = iota
	// Candidate is a mode actively seeking votes to become leader.
	Candidate
	// Leader The single node that handles all client requests and replicates log entries to followers.
	Leader
)

// ServerID uniquely identifies a node in the cluster.
type ServerID uint64

// Term is a logical clock that increases monotonically.
type Term uint64

// CommitResult is sent on the channel returned by Submit() when the entry
// is committed or when an error occurs (e.g., leadership lost).
type CommitResult struct {
	// Index is the log index of the committed entry (0 if error).
	Index uint64

	// Term is the term of the committed entry (0 if error).
	Term Term

	// Error is non-nil if the entry could not be committed
	// (e.g., the node lost leadership before the entry was committed).
	Error error
}
