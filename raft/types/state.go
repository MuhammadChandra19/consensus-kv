package types

import (
	"errors"
	"time"

	"math/rand"
)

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

// Config holds the configuration for a Raft node.
type Config struct {
	// ID is the unique identifier for this server.
	ID ServerID

	// Peers is the list of all server IDs in the cluster (including this node).
	Peers []ServerID

	// ElectionTimeoutMin is the minimum election timeout duration.
	ElectionTimeoutMin time.Duration

	// ElectionTimeoutMax is the maximum election timeout duration.
	ElectionTimeoutMax time.Duration

	// HeartbeatInterval is how often the leader sends heartbeats.
	HeartbeatInterval time.Duration

	// Storage is the persistence backend.
	Storage Storage

	// Transport is the network layer.
	Transport Transport

	// StateMachine is the application state machine.
	StateMachine StateMachine
}

// RandomElectionTimeout Returns a random duration between ElectionTimeoutMin and ElectionTimeoutMax
func (c Config) RandomElectionTimeout() time.Duration {
	diff := c.ElectionTimeoutMax - c.ElectionTimeoutMin
	return c.ElectionTimeoutMin + time.Duration(rand.Int63n(int64(diff)))
}
