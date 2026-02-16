package test

import (
	"testing"
	"time"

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
