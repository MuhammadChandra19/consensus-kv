package raft

import (
	"slices"

	"github.com/muhammadchandra19/consensus-kv/raft/types"
)

func (n *Node) advanceCommitIndex() {
	oldCommitIndex := n.commitIndex

	for i := n.commitIndex + 1; i <= n.log.LastIndex(); i++ {
		entry, ok := n.log.At(i)
		if !ok {
			break
		}

		if entry.Term != n.currentTerm {
			continue
		}

		count := 1
		peers := slices.DeleteFunc(slices.Clone(n.peers), func(s types.ServerID) bool {
			return s == n.id
		})
		for _, peer := range peers {
			if n.matchIndex[peer] >= i {
				count++
			}
		}

		if count >= n.quorum() {
			n.commitIndex = i
		}
	}

	if n.commitIndex > oldCommitIndex {
		select {
		case n.commitNotify <- struct{}{}:
		default:
		}
	}
}

func (n *Node) runCommitApplier() {
	defer n.wg.Done()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.commitNotify:
			n.mu.Lock()
			for n.lastApplied < n.commitIndex {
				nextIdx := n.lastApplied + 1

				// Skip entries below the snapshot boundary
				if nextIdx <= n.log.BaseIndex() {
					n.lastApplied = n.log.BaseIndex()
					continue
				}

				n.lastApplied++
				entry, ok := n.log.At(n.lastApplied)
				if !ok {
					n.mu.Unlock()
					return
				}

				// Resolve the Submit() caller's channel (leader only)
				if ch, ok := n.pendingCommits[n.lastApplied]; ok {
					ch <- types.CommitResult{
						Index: entry.Index,
						Term:  entry.Term,
						Error: nil,
					}
					delete(n.pendingCommits, n.lastApplied)
				}

				commitEntry := types.CommitEntry{
					Index:   entry.Index,
					Term:    entry.Term,
					Command: entry.Command,
				}

				n.mu.Unlock()

				n.stateMachine.Apply(commitEntry)
				n.mu.Lock()
			}
			n.mu.Unlock()
		}
	}
}
