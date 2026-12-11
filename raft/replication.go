package raft

import "time"

// AppendEntries handles log replication and heartbeats from the leader.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false

	if args.Term < rf.currentTerm {
		rf.debugf("rejected AppendEntries from node %d: stale term %d", args.LeaderID, args.Term)
		return
	}

	// A valid leader exists for this term, so candidates step down too.
	rf.becomeFollower(args.Term)
	rf.lastHeard = time.Now()
	reply.Term = rf.currentTerm

	// TODO (stage 2): only succeed if our log matches the leader's:
	//  1. Reject if our log has no entry at PrevLogIndex with PrevLogTerm.
	//  2. Delete conflicting entries after PrevLogIndex and append new ones.
	//  3. If LeaderCommit > commitIndex, set
	//     commitIndex = min(LeaderCommit, index of last new entry).
	reply.Success = true
}

// broadcastAppendEntries sends AppendEntries (or heartbeats) to every peer.
func (rf *Raft) broadcastAppendEntries() {
	rf.mu.Lock()
	if rf.role != Leader {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	argsByPeer := make([]AppendEntriesArgs, rf.numPeers)
	for peer := range rf.numPeers {
		prevLogIndex := rf.nextIndex[peer] - 1
		argsByPeer[peer] = AppendEntriesArgs{
			Term:         term,
			LeaderID:     rf.me,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  rf.log[prevLogIndex].Term,
			LeaderCommit: rf.commitIndex,
		}
	}
	rf.mu.Unlock()

	for peer := range rf.numPeers {
		if peer == rf.me {
			continue
		}
		go func() {
			var reply AppendEntriesReply
			if !rf.transport.SendAppendEntries(peer, &argsByPeer[peer], &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.debugf("node %d has higher term %d, stepping down", peer, reply.Term)
				rf.becomeFollower(reply.Term)
				return
			}

			// TODO (stage 2): if still leader in `term`, update matchIndex/nextIndex
			// on success and call rf.advanceCommitIndex(); on failure decrement
			// nextIndex[peer] so the next round sends earlier entries.
		}()
	}
}

// advanceCommitIndex must be called with rf.mu held.
func (rf *Raft) advanceCommitIndex() {
	// TODO (stage 2): find the highest N > commitIndex such that a majority of
	// matchIndex[i] >= N AND log[N].Term == currentTerm, then set commitIndex = N.
	// Only entries from the current term may be committed by counting replicas.
}
