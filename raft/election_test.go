package raft

import (
	"sync/atomic"
	"testing"
	"time"
)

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

// fakeTransport answers every RPC with a fixed reply, without a real network.
type fakeTransport struct {
	voteReply   RequestVoteReply
	appendReply AppendEntriesReply
	appendCalls atomic.Int32
}

func (f *fakeTransport) SendRequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	*reply = f.voteReply
	return true
}

func (f *fakeTransport) SendAppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	f.appendCalls.Add(1)
	*reply = f.appendReply
	return true
}

func nodeState(rf *Raft) (term int, role Role, votedFor int) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role, rf.votedFor
}

// waitForRole polls until rf has the given role or the timeout expires.
func waitForRole(rf *Raft, want Role, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, role, _ := nodeState(rf); role == want {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

func TestStartElectionWinsWithMajority(t *testing.T) {
	rf := newTestNode(1, nil)
	rf.transport = &fakeTransport{voteReply: RequestVoteReply{Term: 2, VoteGranted: true}}

	rf.startElection()
	if !waitForRole(rf, Leader, time.Second) {
		t.Fatal("candidate with all votes did not become leader")
	}
	if term, _, votedFor := nodeState(rf); term != 2 || votedFor != 0 {
		t.Fatalf("got term=%d votedFor=%d, want term=2 votedFor=0", term, votedFor)
	}
}

func TestStartElectionStaysCandidateWithoutMajority(t *testing.T) {
	rf := newTestNode(1, nil)
	rf.transport = &fakeTransport{voteReply: RequestVoteReply{Term: 2, VoteGranted: false}}

	rf.startElection()
	time.Sleep(50 * time.Millisecond)
	if term, role, votedFor := nodeState(rf); role != Candidate || term != 2 || votedFor != 0 {
		t.Fatalf("got role=%v term=%d votedFor=%d, want Candidate in term 2 voting for itself", role, term, votedFor)
	}
}

func TestStartElectionStepsDownOnHigherTerm(t *testing.T) {
	rf := newTestNode(1, nil)
	rf.transport = &fakeTransport{voteReply: RequestVoteReply{Term: 7, VoteGranted: false}}

	rf.startElection()
	if !waitForRole(rf, Follower, time.Second) {
		t.Fatal("candidate did not step down after seeing a higher term")
	}
	if term, _, votedFor := nodeState(rf); term != 7 || votedFor != -1 {
		t.Fatalf("got term=%d votedFor=%d, want term=7 votedFor=-1", term, votedFor)
	}
}

func TestStartElectionSingleNodeBecomesLeader(t *testing.T) {
	rf := newTestNode(0, nil)
	rf.numPeers = 1

	rf.startElection()
	if _, role, _ := nodeState(rf); role != Leader {
		t.Fatalf("single node got role=%v, want Leader", role)
	}
}

func TestElectionNeverTwoLeadersInSameTerm(t *testing.T) {
	c := newCluster(t, 5)

	sawLeader := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		leaderOfTerm := map[int]int{}
		for i, rf := range c.nodes {
			term, isLeader := rf.GetState()
			if !isLeader {
				continue
			}
			sawLeader = true
			if other, ok := leaderOfTerm[term]; ok {
				t.Fatalf("nodes %d and %d are both leader in term %d", other, i, term)
			}
			leaderOfTerm[term] = i
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !sawLeader {
		t.Fatal("no leader was elected within 2 seconds")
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
