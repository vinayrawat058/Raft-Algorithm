package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type cluster struct {
	t     *testing.T
	net   *Network
	nodes []*Raft

	mu       sync.Mutex
	applied  []map[int]any // applied[node][index] = command
	applyErr string        // first safety violation seen by a collector
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, net: NewNetwork()}
	done := make(chan struct{})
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
		c.applied = append(c.applied, map[int]any{})
		go c.collect(i, ch, done)
	}
	t.Cleanup(func() {
		close(done)
		for _, rf := range c.nodes {
			rf.Kill()
		}
	})
	return c
}

// collect records what node i applies and checks that every node applies
// the same command at each index, in order.
func (c *cluster) collect(i int, ch <-chan ApplyMsg, done <-chan struct{}) {
	for {
		select {
		case <-done:
			return
		case msg := <-ch:
			if !msg.CommandValid {
				continue
			}
			c.mu.Lock()
			if _, seen := c.applied[i][msg.CommandIndex-1]; msg.CommandIndex > 1 && !seen && c.applyErr == "" {
				c.applyErr = fmt.Sprintf("node %d applied index %d before index %d", i, msg.CommandIndex, msg.CommandIndex-1)
			}
			for j := range c.applied {
				if other, ok := c.applied[j][msg.CommandIndex]; ok && other != msg.Command && c.applyErr == "" {
					c.applyErr = fmt.Sprintf("index %d: node %d applied %v but node %d applied %v",
						msg.CommandIndex, i, msg.Command, j, other)
				}
			}
			c.applied[i][msg.CommandIndex] = msg.Command
			c.mu.Unlock()
		}
	}
}

func (c *cluster) checkApplyErr() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applyErr != "" {
		c.t.Fatal(c.applyErr)
	}
}

// nCommitted returns how many nodes have applied the entry at index, and its command.
func (c *cluster) nCommitted(index int) (int, any) {
	c.checkApplyErr()
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	var cmd any
	for i := range c.applied {
		if v, ok := c.applied[i][index]; ok {
			count++
			cmd = v
		}
	}
	return count, cmd
}

// one submits cmd to the current leader and waits until at least `expected`
// nodes have applied it. It retries if leadership changes. Returns the log index.
func (c *cluster) one(cmd any, expected int) int {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for i, rf := range c.nodes {
			if !c.net.IsConnected(i) {
				continue
			}
			index, _, ok := rf.Start(cmd)
			if !ok {
				continue
			}
			waitUntil := time.Now().Add(2 * time.Second)
			for time.Now().Before(waitUntil) {
				if n, got := c.nCommitted(index); n >= expected && got == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("command %v was not applied by %d nodes within 10s", cmd, expected)
	return -1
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

func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 3)

	for i := 1; i <= 3; i++ {
		if n, _ := c.nCommitted(i); n > 0 {
			t.Fatalf("index %d was committed before Start", i)
		}
		if index := c.one(i*100, 3); index != i {
			t.Fatalf("command %d got index %d, want %d", i*100, index, i)
		}
	}
}

func TestStartOnFollowerIsRejected(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader()

	follower := (leader + 1) % 3
	if _, _, ok := c.nodes[follower].Start("x"); ok {
		t.Fatal("Start on a follower returned isLeader=true")
	}
}

func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 3)
	c.one(101, 3)

	leader := c.checkOneLeader()
	follower := (leader + 1) % 3
	c.net.SetConnected(follower, false)

	// The remaining two nodes are still a majority.
	c.one(102, 2)
	c.one(103, 2)

	// Once reconnected, the follower must catch up on everything it missed.
	c.net.SetConnected(follower, true)
	c.one(104, 3)
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 5)
	c.one(10, 5)

	leader := c.checkOneLeader()
	for i := 1; i <= 3; i++ {
		c.net.SetConnected((leader+i)%5, false)
	}

	index, _, ok := c.nodes[leader].Start(20)
	if !ok {
		t.Fatal("leader rejected Start")
	}
	time.Sleep(2 * ElectionTimeoutMax)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("index %d was committed by %d nodes without a majority", index, n)
	}

	for i := 1; i <= 3; i++ {
		c.net.SetConnected((leader+i)%5, true)
	}
	c.one(30, 5)
}

func TestRejoinedLeaderLogIsOverwritten(t *testing.T) {
	c := newCluster(t, 3)
	c.one(101, 3)

	// The old leader keeps accepting commands while cut off, so its log fills
	// up with entries that can never be committed.
	leader1 := c.checkOneLeader()
	c.net.SetConnected(leader1, false)
	for i := range 50 {
		c.nodes[leader1].Start(1000 + i)
	}

	// The other two elect a new leader and commit different entries.
	c.one(201, 2)
	c.one(202, 2)

	// After rejoining, the old leader must discard its uncommitted entries and
	// apply the new leader's entries instead.
	c.net.SetConnected(leader1, true)
	c.one(203, 3)
	for index := 1; index <= 4; index++ {
		if n, _ := c.nCommitted(index); n != 3 {
			t.Fatalf("index %d applied by %d nodes, want 3", index, n)
		}
	}
}

func TestManyCommands(t *testing.T) {
	c := newCluster(t, 5)
	for i := 1; i <= 50; i++ {
		if index := c.one(i, 5); index != i {
			t.Fatalf("command %d got index %d, want %d", i, index, i)
		}
	}
}
