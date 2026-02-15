package raft

import (
	"context"
	"sync"
	"time"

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

	// --- Infrastructure ---
	storage      types.Storage
	transport    types.Transport
	stateMachine types.StateMachine

	// --- Snapshot state ---
	lastSnapshotIndex uint64
	lastSnapshotTerm  types.Term

	// --- Timers and shutdown ---
	electionTimer  *time.Timer
	heartbeatTimer *time.Timer
	ctx            context.Context
	cancelFunc     context.CancelFunc
	wg             sync.WaitGroup // tracks goroutine lifetime

	// --- Goroutine coordination channels ---
	triggerReplication chan struct{} // buffered 1 — Submit() signals immediate replication
	commitNotify       chan struct{} // buffered 1 — signals commit applier to wake up

	// --- Pending client requests (leader only) ---
	// Maps log index to the channel that Submit() returned to the caller.
	pendingCommits map[uint64]chan types.CommitResult
}

func (n *Node) becomeFollower(term types.Term) {
	n.state = types.Follower
	n.currentTerm = term

	n.votedFor = nil
	n.leaderID = nil
}

func (n *Node) becomeLeader() {
	n.state = types.Leader
	n.leaderID = &n.id
}

// NewRaftNode creates a new Raft node with the given configuration.
// The node does not start until Start() is called.
func NewRaftNode(config types.Config) *Node {
	return &Node{
		id:                 config.ID,
		peers:              config.Peers,
		storage:            config.Storage,
		transport:          config.Transport,
		stateMachine:       config.StateMachine,
		log:                types.NewLogEntries(0, 0),
		state:              types.Follower,
		nextIndex:          make(map[types.ServerID]uint64),
		matchIndex:         make(map[types.ServerID]uint64),
		triggerReplication:  make(chan struct{}, 1),
		commitNotify:       make(chan struct{}, 1),
		pendingCommits:     make(map[uint64]chan types.CommitResult),
	}
}

// Start begins the Raft node's operation. It loads persisted state,
// registers the RPC handler with the transport, and starts goroutines.
func (n *Node) Start() error {
	// TODO: load persisted state, register RPC handler, start goroutines
	return nil
}

// Stop gracefully shuts down the Raft node by canceling the context.
// It waits for all goroutines to finish.
func (n *Node) Stop() {
	if n.cancelFunc != nil {
		n.cancelFunc()
	}
	n.wg.Wait()
}

// Submit submits a command to the Raft cluster. Only the leader can accept
// submissions. Returns a channel that will receive exactly one CommitResult
// when the entry is committed or an error occurs.
//
// Returns ErrNotLeader if this node is not the leader.
// Returns ErrShutdown if the node is shutting down.
func (n *Node) Submit(command []byte) (<-chan types.CommitResult, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != types.Leader {
		return nil, types.ErrNotLeader
	}

	// TODO: append entry, persist, trigger replication
	return nil, nil
}

// State returns the current node state (Follower, Candidate, or Leader).
func (n *Node) State() types.NodeState {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state
}

// LeaderID returns the ID of the current leader, or nil if unknown.
func (n *Node) LeaderID() *types.ServerID {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}
