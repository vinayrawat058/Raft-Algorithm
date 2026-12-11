package raft

import (
	"testing"
	"time"
)

type cluster struct {
	t        *testing.T
	net      *Network
	nodes    []*Raft
	applyChs []chan ApplyMsg
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, net: NewNetwork()}
	for i := 0; i < n; i++ {
		ch := make(chan ApplyMsg, 1000)
		rf := New(Config{
			ID:        i,
			NumPeers:  n,
			Transport: c.net.Transport(i),
			Persister: NewMemoryPersister(),
			ApplyCh:   ch,
		})
		c.net.Register(i, rf)
		c.nodes = append(c.nodes, rf)
		c.applyChs = append(c.applyChs, ch)
	}
	t.Cleanup(func() {
		for _, rf := range c.nodes {
			rf.Kill()
		}
	})
	return c
}

// checkOneLeader waits for exactly one leader among connected nodes and returns its ID.
func (c *cluster) checkOneLeader() int {
	c.t.Helper()
	for attempt := 0; attempt < 10; attempt++ {
		time.Sleep(500 * time.Millisecond)

		leadersByTerm := map[int][]int{}
		for i, rf := range c.nodes {
			if !c.net.IsConnected(i) {
				continue
			}
			if term, isLeader := rf.GetState(); isLeader {
				leadersByTerm[term] = append(leadersByTerm[term], i)
			}
		}

		latestTerm := -1
		for term, leaders := range leadersByTerm {
			if len(leaders) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(leaders), leaders)
			}
			latestTerm = max(latestTerm, term)
		}
		if latestTerm != -1 {
			return leadersByTerm[latestTerm][0]
		}
	}
	c.t.Fatalf("expected one leader, got none")
	return -1
}

// checkNoLeader fails if any connected node believes it is the leader.
func (c *cluster) checkNoLeader() {
	c.t.Helper()
	for i, rf := range c.nodes {
		if !c.net.IsConnected(i) {
			continue
		}
		if term, isLeader := rf.GetState(); isLeader {
			c.t.Fatalf("expected no leader, but node %d is leader in term %d", i, term)
		}
	}
}

// countLeaders returns how many nodes, connected or not, believe they are the leader.
func (c *cluster) countLeaders() int {
	n := 0
	for _, rf := range c.nodes {
		if _, isLeader := rf.GetState(); isLeader {
			n++
		}
	}
	return n
}

func TestNewNodeStartsAsFollower(t *testing.T) {
	rf := New(Config{
		ID:        0,
		NumPeers:  1,
		Transport: NewNetwork().Transport(0),
		Persister: NewMemoryPersister(),
		ApplyCh:   make(chan ApplyMsg, 1),
	})
	defer rf.Kill()

	term, isLeader := rf.GetState()
	if term != 0 || isLeader {
		t.Fatalf("got term=%d isLeader=%v, want term=0 isLeader=false", term, isLeader)
	}
}

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader()

	term1, _ := c.nodes[leader].GetState()
	time.Sleep(2 * ElectionTimeoutMax)
	term2, _ := c.nodes[leader].GetState()
	if term1 != term2 {
		t.Fatalf("term changed from %d to %d with no failures", term1, term2)
	}
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3)
	leader1 := c.checkOneLeader()

	c.net.SetConnected(leader1, false)
	leader2 := c.checkOneLeader()
	if leader2 == leader1 {
		t.Fatalf("disconnected node %d is still the leader", leader1)
	}

	// The old leader must step down once it hears about the newer term.
	c.net.SetConnected(leader1, true)
	c.checkOneLeader()
	if n := c.countLeaders(); n != 1 {
		t.Fatalf("after reconnecting the old leader, %d nodes think they are leader, want 1", n)
	}
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader()

	other := (leader + 1) % 3
	c.net.SetConnected(leader, false)
	c.net.SetConnected(other, false)

	// The one remaining node cannot get 2 of 3 votes.
	time.Sleep(2 * ElectionTimeoutMax)
	c.checkNoLeader()

	c.net.SetConnected(other, true)
	c.checkOneLeader()

	c.net.SetConnected(leader, true)
	c.checkOneLeader()
	if n := c.countLeaders(); n != 1 {
		t.Fatalf("with all nodes connected, %d nodes think they are leader, want 1", n)
	}
}
