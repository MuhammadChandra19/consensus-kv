package raft

import (
	"errors"

	"github.com/muhammadchandra19/consensus-kv/raft/types"
)

// TakeSnapshot the public API to trigger log compaction.
func (n *Node) TakeSnapshot() error {
	n.mu.Lock()

	if n.lastApplied <= n.lastSnapshotIndex {
		return nil // nothing new to snapshot.
	}

	snapshotIndex := n.lastApplied
	snapshotTerm, ok := n.log.TermAt(snapshotIndex)
	if !ok {
		return errors.New("Entry is missing")
	}

	n.mu.Unlock()

	data, err := n.stateMachine.Snapshot()
	if err != nil {
		return err
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if snapshotIndex <= n.lastSnapshotIndex {
		return nil
	}

	snapshot := types.Snapshot{
		LastIncludedIndex: snapshotIndex,
		LastIncludedTerm:  snapshotTerm,
		Data:              data,
	}

	err = n.storage.SaveSnapshot(snapshot)
	if err != nil {
		return err
	}

	n.log.InstallSnapshot(snapshotIndex, snapshotTerm)

	n.lastSnapshotIndex = snapshotIndex
	n.lastSnapshotTerm = snapshotTerm

	err = n.storage.SaveState(n.currentTerm, n.votedFor, n.log)
	if err != nil {
		return err
	}

	return nil

}
