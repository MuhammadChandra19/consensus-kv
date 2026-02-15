package raft

import (
	"sync"

	"github.com/muhammadchandra19/consensus-kv/raft/types"
)

// Node is the core Raft consensus module.
type Node struct {
	mu sync.Mutex

	// --- Configuration ---
	id    types.ServerID
	peers []types.ServerID

	// --- Persistent State ---
	currentTerm types.Term
	votedFor    *types.ServerID
	log         []types.LogEntry // index 0 = sentinel

	// --- Volatile state (all servers) ---
	commitIndex uint64
	lastApplied uint64

	// --- Volatile state (leader only) ---
	nextIndex  map[types.ServerID]uint64
	matchIndex map[types.ServerID]uint64

	// --- Current role ---
	state    types.NodeState
	leaderID *types.ServerID
}

func (n *Node) becomeFollower(term types.Term) {
	n.state = types.Follower
	n.currentTerm = term

	n.votedFor = nil
	n.leaderID = nil
}
