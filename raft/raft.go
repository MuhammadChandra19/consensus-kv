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
	log         types.LogEntries // index 0 = sentinel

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

	randomElectionTimeout func() time.Duration

	heartbeatInterval time.Duration
}

func (n *Node) becomeFollower(term types.Term) {

	if n.state == types.Leader {
		for _, ch := range n.pendingCommits {
			ch <- types.CommitResult{Error: types.ErrNotLeader}
		}
		n.pendingCommits = make(map[uint64]chan types.CommitResult)
	}
	n.state = types.Follower
	n.currentTerm = term

	n.votedFor = nil
	n.leaderID = nil

	n.heartbeatTimer.Stop()
	n.resetElectionTimer()
	n.storage.SaveState(n.currentTerm, n.votedFor, n.log)
}

func (n *Node) becomeCandidate() {
	n.state = types.Candidate
	n.currentTerm++
	n.votedFor = &n.id
	n.leaderID = nil

	n.resetElectionTimer()
	n.storage.SaveState(n.currentTerm, n.votedFor, n.log)
}

func (n *Node) becomeLeader() {
	n.state = types.Leader
	n.leaderID = &n.id

	n.electionTimer.Stop()
	for _, peer := range n.peers {
		if peer == n.id {
			continue
		}
		n.nextIndex[peer] = n.log.LastIndex() + 1
		n.matchIndex[peer] = 0
	}

	n.log = append(n.log, types.LogEntry{
		Index:   n.log.LastIndex() + 1,
		Term:    n.currentTerm,
		Command: nil,
	})

	n.storage.SaveState(n.currentTerm, n.votedFor, n.log)

	if !n.heartbeatTimer.Stop() {
		select {
		case <-n.heartbeatTimer.C:
		default:
		}
	}

	n.heartbeatTimer.Reset(n.heartbeatInterval)

	// Signal immediate heartbeat
	select {
	case n.triggerReplication <- struct{}{}:
	default:
	}
}

// NewRaftNode creates a new Raft node with the given configuration.
// The node does not start until Start() is called.
func NewRaftNode(config types.Config) *Node {
	return &Node{
		id:                    config.ID,
		peers:                 config.Peers,
		storage:               config.Storage,
		transport:             config.Transport,
		stateMachine:          config.StateMachine,
		heartbeatInterval:     config.HeartbeatInterval,
		log:                   types.NewLogEntries(0, 0),
		state:                 types.Follower,
		nextIndex:             make(map[types.ServerID]uint64),
		matchIndex:            make(map[types.ServerID]uint64),
		triggerReplication:    make(chan struct{}, 1),
		commitNotify:          make(chan struct{}, 1),
		pendingCommits:        make(map[uint64]chan types.CommitResult),
		randomElectionTimeout: config.RandomElectionTimeout,
	}
}

// Start begins the Raft node's operation. It loads persisted state,
// registers the RPC handler with the transport, and starts goroutines.
func (n *Node) Start() error {
	currentTerm, votedFor, log, err := n.storage.LoadState()
	if err != nil {
		return err
	}

	n.currentTerm = currentTerm
	n.votedFor = votedFor
	n.log = log

	snapshot, err := n.storage.LoadSnapshot()
	if err != nil {
		return err
	}

	if snapshot != nil {
		n.lastSnapshotIndex = snapshot.LastIncludedIndex
		n.lastSnapshotTerm = snapshot.LastIncludedTerm
		n.lastApplied = snapshot.LastIncludedIndex
		n.commitIndex = snapshot.LastIncludedIndex
	}

	n.ctx, n.cancelFunc = context.WithCancel(context.Background())

	n.electionTimer = time.NewTimer(n.randomElectionTimeout())
	// Immediately stop it (only leaders use it)
	n.heartbeatTimer = time.NewTimer(n.heartbeatInterval)
	n.heartbeatTimer.Stop()

	n.transport.Register(n.id, n)

	n.wg.Add(3)
	go n.runElectionTimer()
	go n.runHeartbeatLoop()
	go n.runCommitApplier()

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

	if n.state != types.Leader {
		n.mu.Unlock()
		return nil, types.ErrNotLeader
	}

	newIndex := n.log.LastIndex() + 1
	logEntry := types.LogEntry{
		Index:   newIndex,
		Term:    n.currentTerm,
		Command: command,
	}

	n.log.Append(logEntry)
	n.storage.SaveState(n.currentTerm, n.votedFor, n.log)

	ch := make(chan types.CommitResult, 1)
	n.pendingCommits[newIndex] = ch
	n.mu.Unlock()

	// Signal immediate heartbeat
	select {
	case n.triggerReplication <- struct{}{}:
	default:
	}

	return ch, nil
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

// CurrentTerm returns the node's current term.
func (n *Node) CurrentTerm() types.Term {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

// HandleInstallSnapshot processes an incoming InstallSnapshot RPC from the leader.
func (n *Node) HandleInstallSnapshot(args types.InstallSnapshotArgs) types.InstallSnapshotReply {
	n.mu.Lock()

	reply := types.InstallSnapshotReply{Term: n.currentTerm}

	// 1. Reject if leader's term is behind
	if args.Term < n.currentTerm {
		n.mu.Unlock()
		return reply
	}

	// 2. If leader has a higher term, step down
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	// 3. If we're a Candidate, step down
	if n.state == types.Candidate {
		n.becomeFollower(args.Term)
	}

	// 4. Set leader ID and reset timer
	n.leaderID = &args.LeaderID
	n.resetElectionTimer()
	reply.Term = n.currentTerm

	// 5. Stale snapshot check
	if args.LastIncludedIndex <= n.lastSnapshotIndex {
		n.mu.Unlock()
		return reply
	}

	// 6. Install snapshot into log
	n.log.InstallSnapshot(args.LastIncludedIndex, args.LastIncludedTerm)

	// 7. Update snapshot state
	n.lastSnapshotIndex = args.LastIncludedIndex
	n.lastSnapshotTerm = args.LastIncludedTerm

	// 8. Update volatile state
	if args.LastIncludedIndex > n.commitIndex {
		n.commitIndex = args.LastIncludedIndex
	}
	if args.LastIncludedIndex > n.lastApplied {
		n.lastApplied = args.LastIncludedIndex
	}

	// 9. Persist
	snapshot := types.Snapshot{
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
		Data:              args.Data,
	}
	n.storage.SaveSnapshot(snapshot)
	n.storage.SaveState(n.currentTerm, n.votedFor, n.log)

	// 10. Release mutex before slow Restore
	n.mu.Unlock()

	// 11. Restore state machine
	n.stateMachine.Restore(args.Data)

	return reply
}

// LogBaseIndex returns the log's base index (snapshot boundary) for testing.
func (n *Node) LogBaseIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.log.BaseIndex()
}

func (n *Node) resetElectionTimer() {
	if n.electionTimer == nil {
		return
	}

	if !n.electionTimer.Stop() {
		select {
		case <-n.electionTimer.C:
		default:
		}
	}
	n.electionTimer.Reset(n.randomElectionTimeout())
}

func (n *Node) quorum() int {
	return len(n.peers)/2 + 1
}
