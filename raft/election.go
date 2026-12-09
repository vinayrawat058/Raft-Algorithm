package raft

import (
	"math/rand/v2"
	"time"
)

func randomElectionTimeout() time.Duration {
	return ElectionTimeoutMin + rand.N(ElectionTimeoutMax-ElectionTimeoutMin)
}

// RequestVote handles a vote request from a candidate.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// TODO (stage 1):
	//  1. If args.Term > currentTerm, become follower in that term.
	//  2. Reject if args.Term < currentTerm.
	//  3. Grant the vote if votedFor is -1 or args.CandidateID, AND the
	//     candidate's log is at least as up to date as ours.
	//  4. On granting: set votedFor, persist, reset lastHeard.
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
}

// startElection turns this node into a candidate and requests votes from all peers.
func (rf *Raft) startElection() {
	// TODO (stage 1):
	//  1. Under the lock: currentTerm++, role = Candidate, votedFor = me,
	//     persist, reset lastHeard and pick a new random electionTimeout.
	//  2. Send RequestVote to every peer in its own goroutine, WITHOUT
	//     holding the lock during the RPC.
	//  3. On each reply: if reply.Term > currentTerm, become follower.
	//     Ignore the reply if we are no longer a candidate in that term.
	//  4. With votes from a majority, call rf.becomeLeader().
}

// becomeLeader must be called with rf.mu held.
func (rf *Raft) becomeLeader() {
	rf.role = Leader
	lastIndex, _ := rf.lastLogInfo()
	rf.nextIndex = make([]int, rf.numPeers)
	rf.matchIndex = make([]int, rf.numPeers)
	for i := range rf.nextIndex {
		rf.nextIndex[i] = lastIndex + 1
	}
	rf.matchIndex[rf.me] = lastIndex
	rf.debugf("became leader, last log index %d", lastIndex)
}
