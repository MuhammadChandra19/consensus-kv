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

	if args.PrevLogIndex > 0 {
		prevItem, ok := n.log.TermAt(args.PrevLogIndex)
		if !ok {
			reply.Success = false
			return reply
		}

		if prevItem != args.PrevLogTerm {
			reply.Success = false
			return reply
		}
	}

	if len(args.Entries) > 0 {
		logModified := false

		for i, entry := range args.Entries {
			existingTerm, ok := n.log.TermAt(entry.Index)

			if !ok {
				// Entry doesn't exist yet — append this and all remaining
				n.log.Append(args.Entries[i:]...)
				logModified = true
				break
			}

			if existingTerm != entry.Term {
				// Conflict! Same index, different term.
				// Delete this entry and everything after it.
				n.log.TruncateFrom(entry.Index)
				n.log.Append(args.Entries[i:]...)

				logModified = true
				break
			}
		}

		if logModified {
			n.storage.SaveState(n.currentTerm, n.votedFor, n.log)
		}
	}

	if args.LeaderCommit > n.commitIndex {
		newCommitIndex := min(args.LeaderCommit, n.log.LastIndex())
		if newCommitIndex > n.commitIndex {
			n.commitIndex = newCommitIndex
			select {
			case n.commitNotify <- struct{}{}:
			default:
			}
		}
	}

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
			n.broadcastAppendEntries()
			n.heartbeatTimer.Reset(n.heartbeatInterval)
		case <-n.triggerReplication:
			n.mu.Lock()
			if n.state != types.Leader {
				n.mu.Unlock()
				continue
			}
			n.mu.Unlock()
			n.broadcastAppendEntries()
			n.heartbeatTimer.Reset(n.heartbeatInterval)
		}
	}
}

func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()

	peers := slices.DeleteFunc(slices.Clone(n.peers), func(s types.ServerID) bool {
		return s == n.id
	})

	n.mu.Unlock()

	for _, peer := range peers {
		go n.sendAppendEntries(peer)
	}

}

func (n *Node) sendInstallSnapshot(peer types.ServerID) {
	n.mu.Lock()

	snapshot, err := n.storage.LoadSnapshot()
	if err != nil || snapshot == nil {
		n.mu.Unlock()
		return
	}

	savedTerm := n.currentTerm
	args := types.InstallSnapshotArgs{
		Term:              savedTerm,
		LeaderID:          n.id,
		LastIncludedIndex: snapshot.LastIncludedIndex,
		LastIncludedTerm:  snapshot.LastIncludedTerm,
		Data:              snapshot.Data,
	}

	n.mu.Unlock()

	reply, err := n.transport.SendInstallSnapshot(peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.currentTerm != savedTerm || n.state != types.Leader {
		return
	}

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}

	n.nextIndex[peer] = snapshot.LastIncludedIndex + 1
}

func (n *Node) sendAppendEntries(peer types.ServerID) {
	n.mu.Lock()

	// Snapshot check: if follower is too far behind, send snapshot instead
	if n.nextIndex[peer] <= n.log.BaseIndex() {
		n.mu.Unlock()
		n.sendInstallSnapshot(peer)
		return
	}

	prevLogIndex := n.nextIndex[peer] - 1
	prevLogTerm, _ := n.log.TermAt(prevLogIndex)
	entries := n.log.EntriesFrom(n.nextIndex[peer])
	savedTerm := n.currentTerm
	args := types.AppendEntriesArgs{
		Term:         savedTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}

	n.mu.Unlock()

	reply, err := n.transport.SendAppendEntries(peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.currentTerm != savedTerm || n.state != types.Leader {
		return
	}

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}

	if reply.Success {
		n.nextIndex[peer] = prevLogIndex + uint64(len(entries)) + 1
		n.matchIndex[peer] = prevLogIndex + uint64(len(entries))
		n.advanceCommitIndex()
	} else {
		if n.nextIndex[peer] > 1 {
			n.nextIndex[peer]--
		}
	}

}
