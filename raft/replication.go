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

	// Our log must contain the entry just before the new ones (§5.3).
	if args.PrevLogIndex >= len(rf.log) {
		reply.ConflictTerm = -1
		reply.ConflictIndex = len(rf.log)
		rf.debugf("log too short: missing index %d", args.PrevLogIndex)
		return
	}
	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.ConflictTerm = rf.log[args.PrevLogIndex].Term
		first := args.PrevLogIndex
		for first > 1 && rf.log[first-1].Term == reply.ConflictTerm {
			first--
		}
		reply.ConflictIndex = first
		rf.debugf("log mismatch at index %d: have term %d, leader has term %d",
			args.PrevLogIndex, reply.ConflictTerm, args.PrevLogTerm)
		return
	}

	// Only truncate on an actual conflict: an old, delayed RPC must not delete
	// entries that a newer RPC already appended.
	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index < len(rf.log) && rf.log[index].Term == entry.Term {
			continue
		}
		rf.log = append(rf.log[:index], args.Entries[i:]...)
		rf.persist()
		rf.debugf("appended %d entries, log now ends at index %d", len(args.Entries)-i, len(rf.log)-1)
		break
	}

	lastNewIndex := args.PrevLogIndex + len(args.Entries)
	if newCommit := min(args.LeaderCommit, lastNewIndex); newCommit > rf.commitIndex {
		rf.commitIndex = newCommit
		rf.debugf("commit index advanced to %d", rf.commitIndex)
	}
	reply.Success = true
}

// broadcastAppendEntries sends each peer the log entries it is missing.
// With nothing missing, the message is an empty heartbeat.
func (rf *Raft) broadcastAppendEntries() {
	rf.mu.Lock()
	if rf.role != Leader {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	argsByPeer := make([]AppendEntriesArgs, rf.numPeers)
	for peer := range rf.numPeers {
		next := rf.nextIndex[peer]
		argsByPeer[peer] = AppendEntriesArgs{
			Term:         term,
			LeaderID:     rf.me,
			PrevLogIndex: next - 1,
			PrevLogTerm:  rf.log[next-1].Term,
			// Copied so the RPC never shares memory with rf.log, which can be
			// modified while the RPC is in flight.
			Entries:      append([]LogEntry(nil), rf.log[next:]...),
			LeaderCommit: rf.commitIndex,
		}
	}
	rf.mu.Unlock()

	for peer := range rf.numPeers {
		if peer == rf.me {
			continue
		}
		go func() {
			args := &argsByPeer[peer]
			var reply AppendEntriesReply
			if !rf.transport.SendAppendEntries(peer, args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.debugf("node %d has higher term %d, stepping down", peer, reply.Term)
				rf.becomeFollower(reply.Term)
				return
			}
			if rf.role != Leader || rf.currentTerm != term {
				return
			}

			if reply.Success {
				match := args.PrevLogIndex + len(args.Entries)
				if match > rf.matchIndex[peer] {
					rf.matchIndex[peer] = match
				}
				rf.nextIndex[peer] = max(rf.nextIndex[peer], rf.matchIndex[peer]+1)
				rf.advanceCommitIndex()
				return
			}

			// Ignore a failure if a newer reply already moved nextIndex.
			if rf.nextIndex[peer] != args.PrevLogIndex+1 {
				return
			}
			rf.nextIndex[peer] = rf.nextIndexAfterConflict(&reply)
			rf.debugf("node %d rejected entries, retrying from index %d", peer, rf.nextIndex[peer])
		}()
	}
}

// nextIndexAfterConflict picks where to retry after a follower rejects entries.
// Must be called with rf.mu held.
func (rf *Raft) nextIndexAfterConflict(reply *AppendEntriesReply) int {
	next := reply.ConflictIndex
	if reply.ConflictTerm != -1 {
		for i := len(rf.log) - 1; i > 0 && rf.log[i].Term >= reply.ConflictTerm; i-- {
			if rf.log[i].Term == reply.ConflictTerm {
				next = i + 1
				break
			}
		}
	}
	return max(1, min(next, len(rf.log)))
}

// advanceCommitIndex commits the highest entry stored on a majority of nodes.
// Must be called with rf.mu held.
func (rf *Raft) advanceCommitIndex() {
	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		// Only entries from the current term are committed by counting
		// replicas; earlier ones are committed along with them (§5.4.2, Figure 8).
		// Terms only decrease going backwards, so no earlier n can qualify.
		if rf.log[n].Term != rf.currentTerm {
			return
		}
		count := 0
		for peer := range rf.numPeers {
			if peer == rf.me || rf.matchIndex[peer] >= n {
				count++
			}
		}
		if count > rf.numPeers/2 {
			rf.commitIndex = n
			rf.debugf("commit index advanced to %d", n)
			return
		}
	}
}
