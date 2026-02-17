package test

import (
	"fmt"
	"testing"
	"time"

	"github.com/muhammadchandra19/consensus-kv/raft"
	"github.com/muhammadchandra19/consensus-kv/raft/testutil"
	"github.com/muhammadchandra19/consensus-kv/raft/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_BasicElection(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	// Wait for heartbeats to propagate leaderID to followers
	time.Sleep(200 * time.Millisecond)

	leaderID := leader.LeaderID()
	require.NotNil(t, leaderID)

	leaderCount := 0
	followerCount := 0
	agreedLeaderIDCount := 0
	for _, node := range testCluster.Nodes {
		switch node.State() {
		case types.Leader:
			leaderCount++
		case types.Follower:
			followerCount++
		}

		nodeLeaderID := node.LeaderID()
		if nodeLeaderID != nil && *nodeLeaderID == *leaderID {
			agreedLeaderIDCount++
		}
	}

	assert.Equal(t, 1, leaderCount, "expected exactly one leader")
	assert.Equal(t, 2, followerCount, "expected exactly two followers")
	assert.Equal(t, 3, agreedLeaderIDCount, "all nodes should agree on leader ID")
}

func Test_LeaderFailure_ReElection(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	// 1. Wait for initial leader
	oldLeader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, oldLeader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	oldLeaderID := oldLeader.LeaderID()
	require.NotNil(t, oldLeaderID)
	oldTerm := oldLeader.CurrentTerm()

	// 2. Disconnect the leader — it can no longer send/receive RPCs
	testCluster.Disconnect(*oldLeaderID)

	// 3. Wait for a new leader to be elected from the remaining 2 nodes
	//    Need to wait at least one election timeout (up to 300ms) + election time
	var newLeader *types.ServerID
	deadline := time.After(2 * time.Second)
	for newLeader == nil {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for new leader")
		default:
			for _, node := range testCluster.Nodes {
				nid := node.LeaderID()
				if nid != nil && *nid == *oldLeaderID {
					continue // still thinks old leader is in charge
				}
				if node.State() == types.Leader {
					lid := node.LeaderID()
					newLeader = lid
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// 4. New leader must be a different node
	require.NotNil(t, newLeader)
	assert.NotEqual(t, *oldLeaderID, *newLeader, "new leader should be a different node")

	// 5. New leader's term must be higher
	newLeaderNode := testCluster.NodeByID(*newLeader)
	require.NotNil(t, newLeaderNode)
	newTerm := newLeaderNode.CurrentTerm()
	assert.Greater(t, newTerm, oldTerm, "new leader should have a higher term")
}

func Test_SplitVoteResolution(t *testing.T) {
	// Even number of nodes makes split votes more likely
	testCluster := testutil.NewTestCluster(4)
	defer testCluster.Stop()

	testCluster.Start()

	// May take a few election cycles due to split votes
	leader := testCluster.Leader(3 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected despite possible split votes")

	// Wait for heartbeats to propagate
	time.Sleep(200 * time.Millisecond)

	// Assert exactly one leader exists
	leaderCount := 0
	for _, node := range testCluster.Nodes {
		if node.State() == types.Leader {
			leaderCount++
		}
	}
	assert.Equal(t, 1, leaderCount, "expected exactly one leader")
}

func Test_FollowerRejectsStaleCandidate(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	// Wait for a leader to establish the cluster term
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	// Pick a follower
	var follower *types.ServerID
	for _, node := range testCluster.Nodes {
		if node.State() == types.Follower {
			lid := node.LeaderID()
			if lid != nil {
				follower = lid
				// We want the follower's own ID, not the leader's
				for i, n := range testCluster.Nodes {
					if n == node {
						id := testCluster.IDs[i]
						follower = &id
						break
					}
				}
				break
			}
		}
	}
	require.NotNil(t, follower, "expected to find a follower")

	followerNode := testCluster.NodeByID(*follower)
	require.NotNil(t, followerNode)

	// Send a RequestVote with term 0 (stale — lower than the follower's current term)
	reply := followerNode.HandleRequestVote(types.RequestVoteArgs{
		Term:         0,
		CandidateID:  99, // fake candidate
		LastLogIndex: 0,
		LastLogTerm:  0,
	})

	assert.False(t, reply.VoteGranted, "follower should reject a stale candidate")
	assert.GreaterOrEqual(t, reply.Term, types.Term(1), "reply term should be at least 1")
}

func Test_HigherTermCausesStepDown(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	// Wait for a leader
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	leaderID := leader.LeaderID()
	require.NotNil(t, leaderID)
	currentTerm := leader.CurrentTerm()

	// Send an AppendEntries with a much higher term to the leader
	higherTerm := currentTerm + 10
	leader.HandleAppendEntries(types.AppendEntriesArgs{
		Term:         higherTerm,
		LeaderID:     99, // fake leader ID
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		LeaderCommit: 0,
	})

	// The leader should have stepped down to follower
	assert.Equal(t, types.Follower, leader.State(), "leader should step down to follower")
	assert.Equal(t, higherTerm, leader.CurrentTerm(), "term should match the higher term")
}

func Test_BasicReplication(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	// Wait for a leader
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	chanRes, err := leader.Submit([]byte("SET x=1"))

	time.Sleep(200 * time.Millisecond)
	commitResult := <-chanRes

	assert.Equal(t, true, commitResult.Index > 0)
	assert.Equal(t, true, commitResult.Term > 0)
	assert.Nil(t, err)

	//Wait briefly for state machine propagation (heartbeat carries LeaderCommit).
	time.Sleep(200 * time.Millisecond)

	for _, state := range testCluster.StateMachines {
		assert.Equal(t, 1, len(state.Entries()))

		for _, entry := range state.Entries() {
			assert.Equal(t, []byte("SET x=1"), entry.Command)
		}
	}

}

func Test_MultipleSubmission(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	// Wait for a leader
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	entries := [][]byte{[]byte("SET x=1"), []byte("SET x=2"), []byte("SET x=3"), []byte("SET x=4"), []byte("SET x=5")}
	commitResults := []types.CommitResult{}
	for _, entry := range entries {
		res, err := leader.Submit(entry)
		if err != nil {
			return
		}
		commitResults = append(commitResults, <-res)
	}

	time.Sleep(200 * time.Millisecond)

	for _, commit := range commitResults {
		assert.Equal(t, leader.CurrentTerm(), commit.Term)
	}

	for _, state := range testCluster.StateMachines {
		for i, entry := range state.Entries() {
			assert.Equal(t, entries[i], entry.Command)
		}
	}

}

func Test_FollowerCatchUpAfterDisconnect(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	leaderID := leader.LeaderID()
	require.NotNil(t, leaderID)

	// Find a follower to disconnect
	var disconnectedID types.ServerID
	for _, id := range testCluster.IDs {
		if id != *leaderID {
			disconnectedID = id
			break
		}
	}

	// Disconnect one follower
	testCluster.Disconnect(disconnectedID)

	// Submit 3 entries — they commit with leader + 1 remaining follower (quorum = 2)
	commands := [][]byte{[]byte("cmd-1"), []byte("cmd-2"), []byte("cmd-3")}
	for _, cmd := range commands {
		ch, err := leader.Submit(cmd)
		require.NoError(t, err)
		select {
		case res := <-ch:
			require.NoError(t, res.Error)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for commit")
		}
	}

	// Reconnect the follower
	testCluster.Reconnect(disconnectedID)

	// Wait for the leader's heartbeat to replicate entries + advance commitIndex
	time.Sleep(500 * time.Millisecond)

	// Assert the reconnected follower's state machine has all 3 entries
	sm := testCluster.StateMachineByID(disconnectedID)
	require.NotNil(t, sm)

	appliedEntries := sm.Entries()
	require.Equal(t, 3, len(appliedEntries), "follower should have caught up with all 3 entries")

	for i, entry := range appliedEntries {
		assert.Equal(t, commands[i], entry.Command)
	}
}

func Test_SubmitOnNonLeaderReturnsError(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	// Find a follower
	var follower *raft.Node
	for _, node := range testCluster.Nodes {
		if node.State() == types.Follower {
			follower = node
			break
		}
	}
	require.NotNil(t, follower, "expected to find a follower")

	// Submit on follower should return ErrNotLeader
	ch, err := follower.Submit([]byte("should-fail"))
	assert.Nil(t, ch)
	assert.ErrorIs(t, err, types.ErrNotLeader)
}

func Test_LeadershipLostFailsPendingCommits(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	leaderID := leader.LeaderID()
	require.NotNil(t, leaderID)

	// Isolate the leader — it cannot send/receive any RPCs
	testCluster.Disconnect(*leaderID)

	// Submit on the isolated leader — it appends the entry but can never get quorum
	ch, err := leader.Submit([]byte("will-fail"))
	require.NoError(t, err)
	require.NotNil(t, ch)

	// Wait for the other 2 nodes to elect a new leader
	time.Sleep(1 * time.Second)

	// Reconnect the old leader — it will discover a higher term and step down
	testCluster.Reconnect(*leaderID)

	// Wait for the old leader to receive a heartbeat/vote with higher term
	time.Sleep(500 * time.Millisecond)

	// The pending Submit() channel should receive an error
	select {
	case result := <-ch:
		assert.Error(t, result.Error, "pending commit should fail after leadership loss")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pending commit to fail")
	}
}

func Test_ConflictResolution(t *testing.T) {
	testCluster := testutil.NewTestCluster(5)
	defer testCluster.Stop()

	testCluster.Start()

	// 1. Elect initial leader
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	leaderID := leader.LeaderID()
	require.NotNil(t, leaderID)

	// 2. Submit an entry that gets committed on all 5 nodes
	ch, err := leader.Submit([]byte("committed-entry"))
	require.NoError(t, err)
	select {
	case res := <-ch:
		require.NoError(t, res.Error)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first commit")
	}

	// Wait for all followers to apply
	time.Sleep(300 * time.Millisecond)

	// 3. Partition: isolate S4, S5 from the leader (they won't get new entries)
	//    Keep leader connected to S2, S3
	var minority []types.ServerID
	var majority []types.ServerID
	for _, id := range testCluster.IDs {
		if id == *leaderID {
			continue
		}
		if len(majority) < 2 {
			majority = append(majority, id)
		} else {
			minority = append(minority, id)
		}
	}

	// Disconnect minority from all majority nodes (leader + 2 followers)
	for _, minID := range minority {
		testCluster.Transport.Disconnect(minID, *leaderID)
		for _, majID := range majority {
			testCluster.Transport.Disconnect(minID, majID)
		}
	}

	// 4. Submit entries on the leader (committed with leader + 2 majority followers)
	for _, cmd := range [][]byte{[]byte("majority-1"), []byte("majority-2")} {
		ch, err := leader.Submit(cmd)
		require.NoError(t, err)
		select {
		case res := <-ch:
			require.NoError(t, res.Error)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for majority commit")
		}
	}

	// 5. Heal all partitions
	testCluster.Transport.Heal()

	// 6. Wait for minority nodes to catch up via the leader's replication
	time.Sleep(1 * time.Second)

	// 7. Assert all 5 nodes have the same state machine entries
	expectedCommands := [][]byte{[]byte("committed-entry"), []byte("majority-1"), []byte("majority-2")}

	for _, id := range testCluster.IDs {
		sm := testCluster.StateMachineByID(id)
		require.NotNil(t, sm)
		appliedEntries := sm.Entries()
		require.Equal(t, len(expectedCommands), len(appliedEntries),
			"node %d should have %d entries, got %d", id, len(expectedCommands), len(appliedEntries))
		for i, entry := range appliedEntries {
			assert.Equal(t, expectedCommands[i], entry.Command,
				"node %d entry %d mismatch", id, i)
		}
	}
}

func Test_NoCommitMinority(t *testing.T) {
	testCluster := testutil.NewTestCluster(5)
	defer testCluster.Stop()

	testCluster.Start()

	// 1. Elect initial leader
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	leaderID := leader.LeaderID()
	require.NotNil(t, leaderID)

	ch, err := leader.Submit([]byte("before-partition"))
	require.NoError(t, err)
	select {
	case res := <-ch:
		require.NoError(t, res.Error)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first commit")
	}

	time.Sleep(300 * time.Millisecond)

	// 3. Partition: isolate S4, S5 from the leader (they won't get new entries)
	//    Keep leader connected to S2, S3
	var minority []types.ServerID
	var majority []types.ServerID
	for _, id := range testCluster.IDs {
		if id == *leaderID {
			continue
		}
		if len(majority) < 2 {
			majority = append(majority, id)
		} else {
			minority = append(minority, id)
		}
	}

	// Disconnect minority from all majority nodes (leader + 2 followers)
	for _, minID := range minority {
		testCluster.Transport.Disconnect(minID, *leaderID)
		for _, majID := range majority {
			testCluster.Transport.Disconnect(minID, majID)
		}
	}

	chMajority, err := leader.Submit([]byte("majority-only"))
	require.NoError(t, err)
	select {
	case res := <-chMajority:
		require.NoError(t, res.Error)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first commit")
	}

	time.Sleep(300 * time.Millisecond)

	for _, id := range minority {
		sm := testCluster.StateMachineByID(id)
		entries := sm.Entries()
		assert.Equal(t, 1, len(entries))
	}

	for _, id := range majority {
		sm := testCluster.StateMachineByID(id)
		entries := sm.Entries()
		assert.Equal(t, 2, len(entries))
	}

	testCluster.Transport.Heal()

	time.Sleep(3 * time.Second)

	// 7. Assert all 5 nodes have the same state machine entries
	expectedCommands := [][]byte{[]byte("before-partition"), []byte("majority-only")}

	for _, id := range testCluster.IDs {
		sm := testCluster.StateMachineByID(id)
		require.NotNil(t, sm)
		appliedEntries := sm.Entries()
		require.Equal(t, len(expectedCommands), len(appliedEntries),
			"node %d should have %d entries, got %d", id, len(expectedCommands), len(appliedEntries))
		for i, entry := range appliedEntries {
			assert.Equal(t, expectedCommands[i], entry.Command,
				"node %d entry %d mismatch", id, i)
		}
	}

}

func Test_OldLeaderRevertsAndCathesUp(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	// 1. Elect initial leader
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	ch, err := leader.Submit([]byte("before"))
	require.NoError(t, err)
	select {
	case res := <-ch:
		require.NoError(t, res.Error)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first commit")
	}

	leaderID := leader.LeaderID()
	time.Sleep(300 * time.Millisecond)

	testCluster.Disconnect(*leaderID)

	chFail, err := leader.Submit([]byte("will-fail"))
	require.NoError(t, err)
	require.NotNil(t, chFail)

	// Wait for S2/S3 to elect a new leader
	// Must find a leader that is NOT S1
	var newLeader *raft.Node
	deadline := time.After(2 * time.Second)
	for newLeader == nil {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for new leader")
		default:
			for _, node := range testCluster.Nodes {
				if node.State() == types.Leader && node != leader {
					newLeader = node
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// Submit on new leader — this one commits
	newEntry, err := newLeader.Submit([]byte("new-leader-entry"))
	require.NoError(t, err)
	select {
	case res := <-newEntry:
		require.NoError(t, res.Error)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for commit on new leader")
	}

	// Reconnect S1 to everyone
	testCluster.Reconnect(*leaderID)
	time.Sleep(1 * time.Second)

	// S1 discovers higher term, steps down, fails pending commit
	assert.Equal(t, types.Follower, leader.State())

	select {
	case result := <-chFail:
		assert.Error(t, result.Error) // ErrNotLeader on the CHANNEL
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pending commit to fail")
	}

	expectedCommands := [][]byte{[]byte("before"), []byte("new-leader-entry")}

	for _, id := range testCluster.IDs {
		sm := testCluster.StateMachineByID(id)
		require.NotNil(t, sm)
		appliedEntries := sm.Entries()
		require.Equal(t, len(expectedCommands), len(appliedEntries),
			"node %d should have %d entries, got %d", id, len(expectedCommands), len(appliedEntries))
		for i, entry := range appliedEntries {
			assert.Equal(t, expectedCommands[i], entry.Command,
				"node %d entry %d mismatch", id, i)
		}
	}

}

func Test_PriorTermEntriesNotCommittedDirectly(t *testing.T) {
	testCluster := testutil.NewTestCluster(5)
	defer testCluster.Stop()

	testCluster.Start()

	// 1. Elect initial leader
	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	ch, err := leader.Submit([]byte("initial"))
	require.NoError(t, err)
	select {
	case res := <-ch:
		require.NoError(t, res.Error)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first commit")
	}

	leaderID := leader.LeaderID()
	time.Sleep(300 * time.Millisecond)

	// Phase A — Create a prior-term entry on a majority:
	// - create partition
	var minority []types.ServerID
	var majority []types.ServerID
	for _, id := range testCluster.IDs {
		if id == *leaderID {
			continue
		}
		if len(majority) < 2 {
			majority = append(majority, id)
		} else {
			minority = append(minority, id)
		}
	}

	// - disconnect S4 and S5
	for _, minID := range minority {
		testCluster.Transport.Disconnect(minID, *leaderID)
		for _, majID := range majority {
			testCluster.Transport.Disconnect(minID, majID)
		}
	}

	// - submit on S1 - commits with S1+S2+S3 (quorum=3)
	newEntry, err := leader.Submit([]byte("prior-term"))
	require.NoError(t, err)
	select {
	case res := <-newEntry:
		require.NoError(t, res.Error)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for commit on new leader")
	}
	time.Sleep(300 * time.Millisecond)

	// Phase B — Create a new leader in a higher term:
	// - Disconnect S1 and S2 from everyone (they have "prior-term").
	// - Reconnect S4, S5, and keep S3 connected.
	// - Wait for a new leader among {S3, S4, S5} (say S3, term T+1 or higher).
	testCluster.Transport.Heal()
	testCluster.Disconnect(*leaderID)
	testCluster.Disconnect(majority[0])

	testCluster.Reconnect(minority[0])
	testCluster.Reconnect(minority[1])
	time.Sleep(1 * time.Second)

	// End of Phase B

	// Phase C — Verify the new leader can commit through no-op:
	// - The new leader's becomeLeader() appends a no-op entry.
	// - The no-op replicates to S4, S5 (quorum = 3).
	// - When the no-op commits, "prior-term" and "initial" are implicitly committed on S3, S4, S5.

	var newLeader *raft.Node
	deadline := time.After(3 * time.Second)
	for newLeader == nil {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for new leader in Phase B")
		default:
			for _, node := range testCluster.Nodes {
				if node.State() == types.Leader && node != leader {
					newLeader = node
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	time.Sleep(1 * time.Second)
	// End of Phase C

	// Phase D — Heal and verify full convergence
	testCluster.Transport.Heal()
	time.Sleep(3 * time.Second)

	expectedCommands := [][]byte{[]byte("initial"), []byte("prior-term")}
	for _, id := range testCluster.IDs {
		sm := testCluster.StateMachineByID(id)
		require.NotNil(t, sm)
		appliedEntries := sm.Entries()
		require.Equal(t, len(expectedCommands), len(appliedEntries),
			"node %d should have %d entries, got %d", id, len(expectedCommands), len(appliedEntries))
		for i, entry := range appliedEntries {
			assert.Equal(t, expectedCommands[i], entry.Command,
				"node %d entry %d mismatch", id, i)
		}
	}

}

func Test_SnapshotCompactionAndReplication(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	// Submit 5 entries
	for i := 1; i <= 5; i++ {
		ch, err := leader.Submit([]byte(fmt.Sprintf("cmd-%d", i)))
		require.NoError(t, err)
		select {
		case res := <-ch:
			require.NoError(t, res.Error)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for commit of cmd-%d", i)
		}
	}

	time.Sleep(300 * time.Millisecond)

	// Take snapshot on the leader
	err := leader.TakeSnapshot()
	require.NoError(t, err)

	// Verify log compacted
	assert.Greater(t, leader.LogBaseIndex(), uint64(0), "log should be compacted")

	// Submit 3 more entries
	for i := 6; i <= 8; i++ {
		ch, err := leader.Submit([]byte(fmt.Sprintf("cmd-%d", i)))
		require.NoError(t, err)
		select {
		case res := <-ch:
			require.NoError(t, res.Error)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for commit of cmd-%d", i)
		}
	}

	time.Sleep(300 * time.Millisecond)

	// Assert all 3 state machines have 8 entries in correct order
	for _, id := range testCluster.IDs {
		sm := testCluster.StateMachineByID(id)
		require.NotNil(t, sm)
		entries := sm.Entries()
		require.Equal(t, 8, len(entries), "node %d should have 8 entries, got %d", id, len(entries))
		for i, entry := range entries {
			expected := fmt.Sprintf("cmd-%d", i+1)
			assert.Equal(t, []byte(expected), entry.Command, "node %d entry %d mismatch", id, i)
		}
	}
}

func Test_LaggingFollowerCatchesUpViaSnapshot(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()

	leader := testCluster.Leader(1 * time.Second)
	require.NotNil(t, leader, "expected a leader to be elected")

	time.Sleep(200 * time.Millisecond)

	leaderID := leader.LeaderID()
	require.NotNil(t, leaderID)

	// Submit 5 entries — all 3 nodes get them
	for i := 1; i <= 5; i++ {
		ch, err := leader.Submit([]byte(fmt.Sprintf("cmd-%d", i)))
		require.NoError(t, err)
		select {
		case res := <-ch:
			require.NoError(t, res.Error)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for commit of cmd-%d", i)
		}
	}

	time.Sleep(300 * time.Millisecond)

	// Disconnect one follower
	var disconnectedID types.ServerID
	for _, id := range testCluster.IDs {
		if id != *leaderID {
			disconnectedID = id
			break
		}
	}
	testCluster.Disconnect(disconnectedID)

	// Submit 5 more entries (quorum = leader + remaining follower)
	for i := 6; i <= 10; i++ {
		ch, err := leader.Submit([]byte(fmt.Sprintf("cmd-%d", i)))
		require.NoError(t, err)
		select {
		case res := <-ch:
			require.NoError(t, res.Error)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for commit of cmd-%d", i)
		}
	}

	time.Sleep(300 * time.Millisecond)

	// Take snapshot on leader — compacts all applied entries
	err := leader.TakeSnapshot()
	require.NoError(t, err)

	// Submit 3 more entries
	for i := 11; i <= 13; i++ {
		ch, err := leader.Submit([]byte(fmt.Sprintf("cmd-%d", i)))
		require.NoError(t, err)
		select {
		case res := <-ch:
			require.NoError(t, res.Error)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for commit of cmd-%d", i)
		}
	}

	time.Sleep(300 * time.Millisecond)

	// Reconnect the follower — leader will detect nextIndex <= BaseIndex
	// and send InstallSnapshot instead of AppendEntries
	testCluster.Reconnect(disconnectedID)

	// Wait for InstallSnapshot + normal AppendEntries catch-up
	time.Sleep(2 * time.Second)

	// Verify all 3 state machines have 13 entries in correct order
	for _, id := range testCluster.IDs {
		sm := testCluster.StateMachineByID(id)
		require.NotNil(t, sm)
		entries := sm.Entries()
		require.Equal(t, 13, len(entries),
			"node %d should have 13 entries, got %d", id, len(entries))
		for i, entry := range entries {
			expected := fmt.Sprintf("cmd-%d", i+1)
			assert.Equal(t, []byte(expected), entry.Command,
				"node %d entry %d mismatch", id, i)
		}
	}
}
