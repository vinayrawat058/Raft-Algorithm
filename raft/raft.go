package raft

import (
	"sync"
	"sync/atomic"
	"time"
)

const (
	HeartbeatInterval  = 50 * time.Millisecond
	ElectionTimeoutMin = 150 * time.Millisecond
	ElectionTimeoutMax = 300 * time.Millisecond
	tickInterval       = 10 * time.Millisecond
)

// Config holds everything needed to create a Raft node.
type Config struct {
	ID        int // this node's index in the cluster
	NumPeers  int // total cluster size, including this node
	Transport Transport
	Persister Persister
	ApplyCh   chan<- ApplyMsg
}

// Raft is a single node in a Raft cluster.
type Raft struct {
	mu        sync.Mutex
	me        int
	numPeers  int
	transport Transport
	persister Persister
	applyCh   chan<- ApplyMsg
	dead      atomic.Bool

	// Persistent state: call rf.persist() after every change.
	currentTerm int
	votedFor    int        // -1 if no vote this term
	log         []LogEntry // log[0] is a dummy entry so real entries start at index 1

	// Volatile state.
	role            Role
	commitIndex     int
	lastApplied     int
	lastHeard       time.Time
	electionTimeout time.Duration

	// Leader-only state, reinitialized after each election.
	nextIndex  []int
	matchIndex []int
}

// New creates a Raft node and starts its background goroutines.
func New(cfg Config) *Raft {
	rf := &Raft{
		me:        cfg.ID,
		numPeers:  cfg.NumPeers,
		transport: cfg.Transport,
		persister: cfg.Persister,
		applyCh:   cfg.ApplyCh,
		votedFor:  -1,
		log:       []LogEntry{{Term: 0}},
		role:      Follower,
		lastHeard: time.Now(),
	}
	rf.electionTimeout = randomElectionTimeout()
	rf.readPersist()

	go rf.ticker()
	go rf.applier()
	return rf
}

// GetState returns the current term and whether this node believes it is the leader.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

// Start asks the leader to append a command to the log. It returns immediately,
// without waiting for the command to be committed.
func (rf *Raft) Start(command any) (index int, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.role != Leader {
		return -1, rf.currentTerm, false
	}

	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.persist()
	index = len(rf.log) - 1
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	rf.debugf("appended command %v at index %d", command, index)

	// A single-node cluster has no replies to trigger a commit.
	rf.advanceCommitIndex()
	return index, rf.currentTerm, true
}

// Kill stops the node's background goroutines.
func (rf *Raft) Kill() {
	rf.dead.Store(true)
}

func (rf *Raft) killed() bool {
	return rf.dead.Load()
}

// ticker drives heartbeats when leader and elections when follower or candidate.
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		role := rf.role
		timedOut := time.Since(rf.lastHeard) >= rf.electionTimeout
		rf.mu.Unlock()

		switch {
		case role == Leader:
			rf.broadcastAppendEntries()
			time.Sleep(HeartbeatInterval)
			continue
		case timedOut:
			rf.startElection()
		}
		time.Sleep(tickInterval)
	}
}

// applier sends newly committed entries to the apply channel in order.
func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		var msgs []ApplyMsg
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			msgs = append(msgs, ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.lastApplied].Command,
				CommandIndex: rf.lastApplied,
			})
		}
		rf.mu.Unlock()

		// Sending outside the lock: the receiver may call back into Raft.
		for _, msg := range msgs {
			rf.applyCh <- msg
		}
		time.Sleep(tickInterval)
	}
}

// becomeFollower must be called with rf.mu held.
func (rf *Raft) becomeFollower(term int) {
	if rf.role != Follower || term > rf.currentTerm {
		rf.debugf("becoming follower in term %d", term)
	}
	rf.role = Follower
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persist()
	}
}

// lastLogInfo must be called with rf.mu held.
func (rf *Raft) lastLogInfo() (index int, term int) {
	index = len(rf.log) - 1
	return index, rf.log[index].Term
}
