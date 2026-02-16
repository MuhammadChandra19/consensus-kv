package test

import (
	"testing"
	"time"

	"github.com/muhammadchandra19/consensus-kv/raft/testutil"
	"github.com/muhammadchandra19/consensus-kv/raft/types"
	"github.com/stretchr/testify/assert"
)

func Test_BasicElection(t *testing.T) {
	testCluster := testutil.NewTestCluster(3)
	defer testCluster.Stop()

	testCluster.Start()
	leader := testCluster.Leader(1 * time.Second)
	assert.NotNil(t, leader, "expected a leader to be elected")

	// Wait for heartbeats to propagate leaderID to followers
	time.Sleep(200 * time.Millisecond)

	leaderID := leader.LeaderID()
	assert.NotNil(t, leaderID)

	hasLeader := false
	agreedLeaderIDCount := 0
	for _, node := range testCluster.Nodes {
		if node.State() == types.Leader {
			hasLeader = true
		}

		nodeLeaderID := node.LeaderID()
		if nodeLeaderID != nil && leaderID != nil && *nodeLeaderID == *leaderID {
			agreedLeaderIDCount++
		}
	}

	assert.True(t, hasLeader)
	assert.Equal(t, 3, agreedLeaderIDCount)
}
