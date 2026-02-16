package raft

import (
	"slices"

	"github.com/muhammadchandra19/consensus-kv/raft/types"
)

// HandleRequestVote processes an incoming RequestVote RPC.
func (n *Node) HandleRequestVote(args types.RequestVoteArgs) types.RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := types.RequestVoteReply{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	// 1. Reject if candidate's term is behind
	if args.Term < n.currentTerm {
		return reply
	}

	// 2. if candidate has a higher term, step down
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	// (At this point, n.currentTerm == args.Term)
	reply.Term = n.currentTerm

	// 3. Can we vote for this candidate?
	//    - We haven't voted yet in this term (votedFor == nil), OR
	//    - We already voted for this same candidate (idempotent)
	canVote := (n.votedFor == nil) || (*n.votedFor == args.CandidateID)

	// 4. Is the candidate's log at least as up-to-date as ours?
	logOk := n.isLogUpToDate(args.LastLogTerm, args.LastLogIndex)

	if canVote && logOk {
		n.votedFor = &args.CandidateID
		n.resetElectionTimer()
		n.storage.SaveState(n.currentTerm, n.votedFor, n.log)
		reply.VoteGranted = true
	}

	return reply

}

func (n *Node) isLogUpToDate(candidateLastTerm types.Term, candidateLastIndex uint64) bool {
	myLastTerm := n.log.LastTerm()
	myLastIndex := n.log.LastIndex()

	if candidateLastTerm != myLastTerm {
		return candidateLastTerm > myLastTerm
	}

	return candidateLastIndex >= myLastIndex
}

func (n *Node) runElectionTimer() {
	defer n.wg.Done()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.electionTimer.C:
			n.mu.Lock()
			if n.state == types.Leader {
				n.resetElectionTimer()
				n.mu.Unlock()
				continue
			}
			n.mu.Unlock()
			n.startElection()
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()

	n.becomeCandidate()

	savedTerm := n.currentTerm
	savedID := n.id
	savedLastLogIdx := n.log.LastIndex()
	savedLastLogTerm := n.log.LastTerm()
	peers := slices.DeleteFunc(slices.Clone(n.peers), func(s types.ServerID) bool {
		return s == n.id
	})
	votesReceived := 1

	n.mu.Unlock()

	for _, peer := range peers {
		go func(p types.ServerID) {
			args := types.RequestVoteArgs{
				Term:         savedTerm,
				CandidateID:  savedID,
				LastLogIndex: savedLastLogIdx,
				LastLogTerm:  savedLastLogTerm,
			}

			reply, err := n.transport.SendRequestVote(peer, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if n.currentTerm != savedTerm {
				return
			}

			if n.state != types.Candidate {
				return
			}

			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
				return
			}

			if reply.VoteGranted {
				votesReceived++

				if votesReceived >= n.quorum() {
					n.becomeLeader()
				}
			}

		}(peer)
	}
}
