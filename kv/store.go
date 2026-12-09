// Package kv is a key-value store replicated with Raft (stage 5).
package kv

import (
	"encoding/gob"
	"sync"

	"goraft/raft"
)

// Op is a command stored in the Raft log.
type Op struct {
	Kind  string // "put" or "delete"
	Key   string
	Value string
}

func init() {
	// Commands travel as `any` inside LogEntry, so gob must know the concrete type.
	gob.Register(Op{})
}

type Store struct {
	rf   *raft.Raft
	mu   sync.Mutex
	data map[string]string
}

func NewStore(rf *raft.Raft, applyCh <-chan raft.ApplyMsg) *Store {
	s := &Store{rf: rf, data: make(map[string]string)}
	go s.applyLoop(applyCh)
	return s
}

// Put submits a write to Raft. It returns false if this node is not the leader.
func (s *Store) Put(key, value string) bool {
	// TODO (stage 5): wait until the entry at the returned index is applied
	// before reporting success to the client.
	_, _, isLeader := s.rf.Start(Op{Kind: "put", Key: key, Value: value})
	return isLeader
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

func (s *Store) applyLoop(applyCh <-chan raft.ApplyMsg) {
	for msg := range applyCh {
		op, ok := msg.Command.(Op)
		if !msg.CommandValid || !ok {
			continue
		}
		s.mu.Lock()
		switch op.Kind {
		case "put":
			s.data[op.Key] = op.Value
		case "delete":
			delete(s.data, op.Key)
		}
		s.mu.Unlock()
	}
}
