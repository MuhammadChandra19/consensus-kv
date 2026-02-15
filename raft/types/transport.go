package types

// Transport provides the network layer for Raft RPCs.
type Transport interface {
	// SendRequestVote sends a RequestVote RPC to the target node and waits
	// for a response. Returns an error if the target is unreachable.
	SendRequestVote(target ServerID, args RequestVoteArgs) (RequestVoteReply, error)

	// SendAppendEntries sends an AppendEntries RPC to the target node and waits
	// for a response. Returns an error if the target is unreachable.
	SendAppendEntries(target ServerID, args AppendEntriesArgs) (AppendEntriesReply, error)

	// SendInstallSnapshot sends an InstallSnapshot RPC to the target node and
	// waits for a response. Returns an error if the target is unreachable.
	SendInstallSnapshot(target ServerID, args InstallSnapshotArgs) (InstallSnapshotReply, error)

	// Register registers a handler to receive incoming RPCs for the given server.
	Register(id ServerID, handler RPCHandler)
}

// RPCHandler handles incoming RPCs directed at a Raft node.
type RPCHandler interface {
	// HandleRequestVote processes an incoming RequestVote RPC.
	HandleRequestVote(args RequestVoteArgs) RequestVoteReply

	// HandleAppendEntries processes an incoming AppendEntries RPC.
	HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply

	// HandleInstallSnapshot processes an incoming InstallSnapshot RPC.
	HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply
}
