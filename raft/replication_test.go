package raft

import (
	"testing"
	"time"
)

func appendEntries(rf *Raft, term, leader int) AppendEntriesReply {
	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: term, LeaderID: leader}, &reply)
	return reply
}

func TestAppendEntriesRejectsStaleTerm(t *testing.T) {
	rf := newTestNode(5, nil)
	before := rf.lastHeard

	reply := appendEntries(rf, 4, 1)
	if reply.Success || reply.Term != 5 {
		t.Fatalf("got success=%v term=%d, want success=false term=5", reply.Success, reply.Term)
	}
	if rf.lastHeard != before {
		t.Fatal("a stale heartbeat must not reset the election timer")
	}
}

func TestAppendEntriesHeartbeatResetsTimer(t *testing.T) {
	rf := newTestNode(3, nil)
	rf.lastHeard = time.Now().Add(-time.Hour)

	reply := appendEntries(rf, 3, 1)
	if !reply.Success || reply.Term != 3 {
		t.Fatalf("got success=%v term=%d, want success=true term=3", reply.Success, reply.Term)
	}
	if time.Since(rf.lastHeard) > time.Second {
		t.Fatal("heartbeat from the current leader did not reset the election timer")
	}
}

func TestAppendEntriesCandidateStepsDown(t *testing.T) {
	rf := newTestNode(3, nil)
	rf.role = Candidate
	rf.votedFor = rf.me

	appendEntries(rf, 3, 1)
	if rf.role != Follower || rf.currentTerm != 3 || rf.votedFor != rf.me {
		t.Fatalf("got role=%v term=%d votedFor=%d, want Follower in term 3 keeping its vote",
			rf.role, rf.currentTerm, rf.votedFor)
	}
}

func TestAppendEntriesHigherTermUpdatesTerm(t *testing.T) {
	rf := newTestNode(3, nil)
	rf.role = Leader
	rf.votedFor = rf.me

	appendEntries(rf, 6, 1)
	if rf.role != Follower || rf.currentTerm != 6 || rf.votedFor != -1 {
		t.Fatalf("got role=%v term=%d votedFor=%d, want Follower in term 6 with no vote",
			rf.role, rf.currentTerm, rf.votedFor)
	}
}

// newTestLeader returns a 3-node leader using the given fake transport.
func newTestLeader(term int, transport *fakeTransport) *Raft {
	rf := newTestNode(term, nil)
	rf.transport = transport
	rf.becomeLeader()
	return rf
}

func waitForCalls(f *fakeTransport, want int32, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if f.appendCalls.Load() >= want {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

func TestBroadcastSendsHeartbeatToEveryPeer(t *testing.T) {
	transport := &fakeTransport{appendReply: AppendEntriesReply{Term: 2, Success: true}}
	rf := newTestLeader(2, transport)

	rf.broadcastAppendEntries()
	if !waitForCalls(transport, 2, time.Second) {
		t.Fatalf("got %d heartbeats, want 2 (one per other peer)", transport.appendCalls.Load())
	}
	time.Sleep(20 * time.Millisecond)
	if got := transport.appendCalls.Load(); got != 2 {
		t.Fatalf("got %d heartbeats, want exactly 2", got)
	}
	if _, role, _ := nodeState(rf); role != Leader {
		t.Fatalf("leader became %v after successful heartbeats", role)
	}
}

func TestBroadcastStepsDownOnHigherTerm(t *testing.T) {
	transport := &fakeTransport{appendReply: AppendEntriesReply{Term: 9}}
	rf := newTestLeader(2, transport)

	rf.broadcastAppendEntries()
	if !waitForRole(rf, Follower, time.Second) {
		t.Fatal("leader did not step down after a reply with a higher term")
	}
	if term, _, _ := nodeState(rf); term != 9 {
		t.Fatalf("term = %d, want 9", term)
	}
}

func TestBroadcastDoesNothingWhenNotLeader(t *testing.T) {
	transport := &fakeTransport{}
	rf := newTestNode(2, nil)
	rf.transport = transport

	rf.broadcastAppendEntries()
	time.Sleep(20 * time.Millisecond)
	if got := transport.appendCalls.Load(); got != 0 {
		t.Fatalf("follower sent %d heartbeats, want 0", got)
	}
}
