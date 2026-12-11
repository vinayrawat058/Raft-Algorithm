package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync"
)

// Persister stores Raft's persistent state so it survives restarts.
type Persister interface {
	Save(state []byte) error
	Load() ([]byte, error)
}

// MemoryPersister keeps state in memory. Used in tests to simulate restarts.
type MemoryPersister struct {
	mu    sync.Mutex
	state []byte
}

func NewMemoryPersister() *MemoryPersister {
	return &MemoryPersister{}
}

func (p *MemoryPersister) Save(state []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = bytes.Clone(state)
	return nil
}

func (p *MemoryPersister) Load() ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return bytes.Clone(p.state), nil
}

// FilePersister stores state in a file on disk.
type FilePersister struct {
	path string
}

func NewFilePersister(path string) *FilePersister {
	return &FilePersister{path: path}
}

// Save writes to a temporary file and renames it over the old one, so a crash
// mid-write leaves either the old state or the new state, never a mix.
func (p *FilePersister) Save(state []byte) error {
	tmp := p.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(state); err != nil {
		f.Close()
		return err
	}
	// Raft must not reply to an RPC until its state is on disk (Figure 2).
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, p.path)
}

func (p *FilePersister) Load() ([]byte, error) {
	data, err := os.ReadFile(p.path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return data, err
}

type persistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
}

// persist must be called with rf.mu held, before replying to any RPC that
// changed currentTerm, votedFor or log.
func (rf *Raft) persist() {
	var buf bytes.Buffer
	state := persistentState{rf.currentTerm, rf.votedFor, rf.log}
	if err := gob.NewEncoder(&buf).Encode(state); err != nil {
		panic(fmt.Sprintf("raft: encode state: %v", err))
	}
	if err := rf.persister.Save(buf.Bytes()); err != nil {
		panic(fmt.Sprintf("raft: save state: %v", err))
	}
}

func (rf *Raft) readPersist() {
	data, err := rf.persister.Load()
	if err != nil {
		panic(fmt.Sprintf("raft: load state: %v", err))
	}
	if len(data) == 0 {
		return
	}
	var state persistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&state); err != nil {
		panic(fmt.Sprintf("raft: decode state: %v", err))
	}
	rf.currentTerm = state.CurrentTerm
	rf.votedFor = state.VotedFor
	rf.log = state.Log
}
