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

// terms builds log entries (starting at index 1) with the given terms.
func terms(ts ...int) []LogEntry {
	entries := make([]LogEntry, len(ts))
	for i, term := range ts {
		entries[i] = LogEntry{Term: term, Command: i + 1}
	}
	return entries
}

func logTerms(rf *Raft) []int {
	var ts []int
	for _, e := range rf.log[1:] {
		ts = append(ts, e.Term)
	}
	return ts
}

func sameInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestAppendEntriesLogTooShort(t *testing.T) {
	rf := newTestNode(2, terms(1))

	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: 2, PrevLogIndex: 3, PrevLogTerm: 2}, &reply)
	if reply.Success || reply.ConflictTerm != -1 || reply.ConflictIndex != 2 {
		t.Fatalf("got success=%v conflictTerm=%d conflictIndex=%d, want false, -1, 2",
			reply.Success, reply.ConflictTerm, reply.ConflictIndex)
	}
}

func TestAppendEntriesTermMismatch(t *testing.T) {
	rf := newTestNode(3, terms(1, 2, 2, 2))

	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3}, &reply)
	if reply.Success || reply.ConflictTerm != 2 || reply.ConflictIndex != 2 {
		t.Fatalf("got success=%v conflictTerm=%d conflictIndex=%d, want false, 2, 2 (first index of term 2)",
			reply.Success, reply.ConflictTerm, reply.ConflictIndex)
	}
}

func TestAppendEntriesAppendsNewEntries(t *testing.T) {
	rf := newTestNode(2, terms(1))

	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{
		Term: 2, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: terms(2, 2), LeaderCommit: 2,
	}, &reply)
	if !reply.Success {
		t.Fatal("expected success")
	}
	if got := logTerms(rf); !sameInts(got, []int{1, 2, 2}) {
		t.Fatalf("log terms = %v, want [1 2 2]", got)
	}
	if rf.commitIndex != 2 {
		t.Fatalf("commitIndex = %d, want 2", rf.commitIndex)
	}
}

func TestAppendEntriesTruncatesConflictingEntries(t *testing.T) {
	rf := newTestNode(3, terms(1, 1, 1))

	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: 3, PrevLogIndex: 1, PrevLogTerm: 1, Entries: terms(3)}, &reply)
	if got := logTerms(rf); !sameInts(got, []int{1, 3}) {
		t.Fatalf("log terms = %v, want [1 3]", got)
	}
}

func TestAppendEntriesStaleRPCDoesNotTruncate(t *testing.T) {
	rf := newTestNode(1, terms(1, 1, 1))

	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, PrevLogIndex: 0, PrevLogTerm: 0, Entries: terms(1)}, &reply)
	if got := logTerms(rf); !sameInts(got, []int{1, 1, 1}) {
		t.Fatalf("log terms = %v, want [1 1 1] (an old RPC must not delete later entries)", got)
	}
}

func TestAppendEntriesCommitIndexCappedAtLastNewEntry(t *testing.T) {
	rf := newTestNode(1, terms(1, 1, 1))

	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3}, &reply)
	if rf.commitIndex != 1 {
		t.Fatalf("commitIndex = %d, want 1 (entries after PrevLogIndex are not verified yet)", rf.commitIndex)
	}
}

func TestAdvanceCommitIndexNeedsMajority(t *testing.T) {
	rf := newTestNode(2, terms(2, 2))
	rf.becomeLeader()

	rf.advanceCommitIndex()
	if rf.commitIndex != 0 {
		t.Fatalf("commitIndex = %d with no replicas, want 0", rf.commitIndex)
	}

	rf.matchIndex[1] = 2
	rf.advanceCommitIndex()
	if rf.commitIndex != 2 {
		t.Fatalf("commitIndex = %d with 2 of 3 replicas, want 2", rf.commitIndex)
	}
}

func TestAdvanceCommitIndexSkipsOlderTerms(t *testing.T) {
	// Figure 8: an entry from an earlier term must not be committed just
	// because a majority stores it.
	rf := newTestNode(3, terms(2, 2))
	rf.becomeLeader()
	rf.matchIndex[1], rf.matchIndex[2] = 2, 2

	rf.advanceCommitIndex()
	if rf.commitIndex != 0 {
		t.Fatalf("commitIndex = %d, want 0 (entries are from term 2, leader is in term 3)", rf.commitIndex)
	}

	rf.log = append(rf.log, LogEntry{Term: 3})
	rf.matchIndex[1] = 3
	rf.advanceCommitIndex()
	if rf.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 (a current-term entry commits everything before it)", rf.commitIndex)
	}
}

func TestNextIndexAfterConflict(t *testing.T) {
	rf := newTestNode(5, terms(1, 1, 4, 4, 5))

	tests := []struct {
		name  string
		reply AppendEntriesReply
		want  int
	}{
		{"follower log too short", AppendEntriesReply{ConflictTerm: -1, ConflictIndex: 2}, 2},
		{"leader also has the conflicting term", AppendEntriesReply{ConflictTerm: 4, ConflictIndex: 3}, 5},
		{"leader lacks the conflicting term", AppendEntriesReply{ConflictTerm: 3, ConflictIndex: 3}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := rf.nextIndexAfterConflict(&tt.reply); got != tt.want {
				t.Fatalf("nextIndex = %d, want %d", got, tt.want)
			}
		})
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
