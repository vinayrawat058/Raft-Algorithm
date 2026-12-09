package raft

import "testing"

// newTestNode builds a node without starting its background goroutines.
func newTestNode(term int, log []LogEntry) *Raft {
	return &Raft{
		me:          0,
		numPeers:    3,
		persister:   NewMemoryPersister(),
		currentTerm: term,
		votedFor:    -1,
		log:         append([]LogEntry{{Term: 0}}, log...),
		role:        Follower,
	}
}

func requestVote(rf *Raft, term, candidate, lastLogIndex, lastLogTerm int) RequestVoteReply {
	var reply RequestVoteReply
	rf.RequestVote(&RequestVoteArgs{
		Term:         term,
		CandidateID:  candidate,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}, &reply)
	return reply
}

func TestRequestVoteGrantsToUpToDateCandidate(t *testing.T) {
	rf := newTestNode(1, nil)

	reply := requestVote(rf, 2, 1, 0, 0)
	if !reply.VoteGranted || reply.Term != 2 {
		t.Fatalf("got granted=%v term=%d, want granted=true term=2", reply.VoteGranted, reply.Term)
	}
	if rf.currentTerm != 2 || rf.votedFor != 1 {
		t.Fatalf("got currentTerm=%d votedFor=%d, want 2 and 1", rf.currentTerm, rf.votedFor)
	}
}

func TestRequestVoteRejectsStaleTerm(t *testing.T) {
	rf := newTestNode(5, nil)

	reply := requestVote(rf, 4, 1, 0, 0)
	if reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("got granted=%v term=%d, want granted=false term=5", reply.VoteGranted, reply.Term)
	}
	if rf.votedFor != -1 {
		t.Fatalf("votedFor = %d, want -1", rf.votedFor)
	}
}

func TestRequestVoteOneVotePerTerm(t *testing.T) {
	rf := newTestNode(1, nil)

	if !requestVote(rf, 2, 1, 0, 0).VoteGranted {
		t.Fatal("first candidate should get the vote")
	}
	if requestVote(rf, 2, 2, 0, 0).VoteGranted {
		t.Fatal("second candidate in the same term should be rejected")
	}
	if !requestVote(rf, 2, 1, 0, 0).VoteGranted {
		t.Fatal("a repeated request from the same candidate should be granted again")
	}
	if !requestVote(rf, 3, 2, 0, 0).VoteGranted {
		t.Fatal("a new term should allow a new vote")
	}
}

func TestRequestVoteLogUpToDateCheck(t *testing.T) {
	// Our log: index 1 (term 1), index 2 (term 2), index 3 (term 2).
	ourLog := []LogEntry{{Term: 1}, {Term: 2}, {Term: 2}}

	tests := []struct {
		name         string
		lastLogIndex int
		lastLogTerm  int
		want         bool
	}{
		{"identical log", 3, 2, true},
		{"same last term, longer log", 5, 2, true},
		{"same last term, shorter log", 2, 2, false},
		{"higher last term, shorter log", 1, 3, true},
		{"lower last term, longer log", 10, 1, false},
		{"empty log", 0, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rf := newTestNode(2, ourLog)
			got := requestVote(rf, 3, 1, tt.lastLogIndex, tt.lastLogTerm).VoteGranted
			if got != tt.want {
				t.Fatalf("granted=%v, want %v", got, tt.want)
			}
		})
	}
}

func TestRequestVoteHigherTermMakesLeaderStepDown(t *testing.T) {
	rf := newTestNode(2, nil)
	rf.role = Leader

	requestVote(rf, 3, 1, 0, 0)
	if rf.role != Follower || rf.currentTerm != 3 {
		t.Fatalf("got role=%v term=%d, want Follower in term 3", rf.role, rf.currentTerm)
	}
}

func TestRequestVotePersistsVote(t *testing.T) {
	rf := newTestNode(1, nil)
	requestVote(rf, 2, 1, 0, 0)

	restarted := &Raft{persister: rf.persister, votedFor: -1}
	restarted.readPersist()
	if restarted.currentTerm != 2 || restarted.votedFor != 1 {
		t.Fatalf("after restart got term=%d votedFor=%d, want 2 and 1", restarted.currentTerm, restarted.votedFor)
	}
}
