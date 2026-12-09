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

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		rf.debugf("rejected vote for node %d: stale term %d", args.CandidateID, args.Term)
		return
	}
	if rf.votedFor != -1 && rf.votedFor != args.CandidateID {
		rf.debugf("rejected vote for node %d: already voted for node %d", args.CandidateID, rf.votedFor)
		return
	}
	if !rf.candidateLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
		rf.debugf("rejected vote for node %d: its log is behind ours", args.CandidateID)
		return
	}

	rf.votedFor = args.CandidateID
	rf.persist()
	rf.lastHeard = time.Now()
	reply.VoteGranted = true
	rf.debugf("granted vote to node %d", args.CandidateID)
}

// candidateLogUpToDate reports whether a candidate's log is at least as up to
// date as ours (§5.4.1): a later last term wins; with equal last terms, the
// longer log wins. Must be called with rf.mu held.
func (rf *Raft) candidateLogUpToDate(lastLogIndex, lastLogTerm int) bool {
	myIndex, myTerm := rf.lastLogInfo()
	if lastLogTerm != myTerm {
		return lastLogTerm > myTerm
	}
	return lastLogIndex >= myIndex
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
