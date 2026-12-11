package raft

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestFilePersisterRoundTrip(t *testing.T) {
	p := NewFilePersister(filepath.Join(t.TempDir(), "node.state"))

	if data, err := p.Load(); err != nil || data != nil {
		t.Fatalf("Load before any Save: got %q, %v; want nil, nil", data, err)
	}

	for _, want := range [][]byte{[]byte("first"), []byte("second, longer state")} {
		if err := p.Save(want); err != nil {
			t.Fatalf("Save: %v", err)
		}
		got, err := p.Load()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Load: got %q, %v; want %q", got, err, want)
		}
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	p := NewFilePersister(filepath.Join(t.TempDir(), "node.state"))
	newNode := func() *Raft {
		return New(Config{
			ID:        0,
			NumPeers:  3,
			Transport: &fakeTransport{},
			Persister: p,
			ApplyCh:   make(chan ApplyMsg, 10),
		})
	}

	rf := newNode()
	if !requestVote(rf, 5, 1, 0, 0).VoteGranted {
		t.Fatal("expected vote for node 1 in term 5")
	}
	rf.mu.Lock()
	rf.log = append(rf.log, LogEntry{Term: 5, Command: "x"})
	rf.persist()
	rf.mu.Unlock()
	rf.Kill()

	restarted := newNode()
	defer restarted.Kill()

	restarted.mu.Lock()
	term, votedFor, logLen := restarted.currentTerm, restarted.votedFor, len(restarted.log)
	restarted.mu.Unlock()
	if term != 5 || votedFor != 1 || logLen != 2 {
		t.Fatalf("after restart got term=%d votedFor=%d log length=%d, want 5, 1, 2", term, votedFor, logLen)
	}

	// The restarted node must not vote for a different candidate in the same
	// term, or two leaders could be elected in term 5.
	if requestVote(restarted, 5, 2, 1, 5).VoteGranted {
		t.Fatal("restarted node voted twice in term 5")
	}
}
