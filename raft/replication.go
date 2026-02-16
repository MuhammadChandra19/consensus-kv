package raft

import (
	"slices"

	"github.com/muhammadchandra19/consensus-kv/raft/types"
)

// HandleAppendEntries processes an incoming AppendEntries RPC.
func (n *Node) HandleAppendEntries(args types.AppendEntriesArgs) types.AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := types.AppendEntriesReply{
		Term:    n.currentTerm,
		Success: false,
	}

	// 1. Reject if leader's term is behind
	if args.Term < n.currentTerm {
		return reply
	}

	// 2. If leader has a higher term, step down
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	// 3. If we're a Candidate and see a leader with our term, step down
	//    (there's already a legitimate leader for this term)
	if n.state == types.Candidate {
		n.becomeFollower(args.Term)
	}

	// 4. We now know who the leader is
	n.leaderID = &args.LeaderID

	// 5. Reset election timer — the leader is alive
	n.resetElectionTimer()

	// 6. Update reply term (may have changed in step 2)
	reply.Term = n.currentTerm

	// 7. TODO (next milestone): consistency check, append entries, update commitIndex
	//    For now, just acknowledge the heartbeat
	reply.Success = true

	return reply
}

func (n *Node) runHeartbeatLoop() {
	defer n.wg.Done()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.heartbeatTimer.C:
			n.mu.Lock()
			if n.state != types.Leader {
				n.mu.Unlock()
				continue
			}
			n.mu.Unlock()
			n.sendHeartbeats()
			n.heartbeatTimer.Reset(n.heartbeatInterval)
		case <-n.triggerReplication:
			n.mu.Lock()
			if n.state != types.Leader {
				n.mu.Unlock()
				continue
			}
			n.mu.Unlock()
			n.sendHeartbeats()
			n.heartbeatTimer.Reset(n.heartbeatInterval)
		}
	}
}

func (n *Node) sendHeartbeats() {
	n.mu.Lock()
	savedTerm := n.currentTerm
	savedID := n.id
	savedCommit := n.commitIndex
	lastLogIndex := n.log.LastIndex()
	lastLogTerm := n.log.LastTerm()
	peers := slices.DeleteFunc(slices.Clone(n.peers), func(s types.ServerID) bool {
		return s == n.id
	})

	n.mu.Unlock()

	for _, peer := range peers {
		go func(p types.ServerID) {
			args := types.AppendEntriesArgs{
				Term:         savedTerm,
				LeaderID:     savedID,
				PrevLogIndex: lastLogIndex,
				PrevLogTerm:  lastLogTerm,
				Entries:      nil, // empty - heartbeat only
				LeaderCommit: savedCommit,
			}

			reply, err := n.transport.SendAppendEntries(peer, args)
			if err != nil {
				return // peer unreachable
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// Stale Check
			if n.currentTerm != savedTerm || n.state != types.Leader {
				return
			}

			// Higher term discovered

			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
			}
		}(peer)
	}
}
