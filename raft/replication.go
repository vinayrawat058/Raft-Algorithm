package raft

// AppendEntries handles log replication and heartbeats from the leader.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// TODO (stage 1): reject if args.Term < currentTerm; otherwise become
	// follower in args.Term and reset lastHeard.
	//
	// TODO (stage 2):
	//  1. Reject if our log has no entry at PrevLogIndex with PrevLogTerm.
	//  2. Delete conflicting entries after PrevLogIndex and append new ones.
	//  3. If LeaderCommit > commitIndex, set
	//     commitIndex = min(LeaderCommit, index of last new entry).
	reply.Term = rf.currentTerm
	reply.Success = false
}

// broadcastAppendEntries sends AppendEntries (or heartbeats) to every peer.
func (rf *Raft) broadcastAppendEntries() {
	// TODO (stage 1): send empty AppendEntries to each peer in its own goroutine.
	// If a reply has a higher term, become follower.
	//
	// TODO (stage 2): send entries starting at nextIndex[peer]. On success update
	// matchIndex/nextIndex and call rf.advanceCommitIndex(); on failure
	// decrement nextIndex[peer] and retry.
}

// advanceCommitIndex must be called with rf.mu held.
func (rf *Raft) advanceCommitIndex() {
	// TODO (stage 2): find the highest N > commitIndex such that a majority of
	// matchIndex[i] >= N AND log[N].Term == currentTerm, then set commitIndex = N.
	// Only entries from the current term may be committed by counting replicas.
}
