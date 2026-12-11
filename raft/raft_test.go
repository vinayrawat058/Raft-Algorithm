package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type cluster struct {
	t          *testing.T
	net        *Network
	nodes      []*Raft
	persisters []*MemoryPersister
	done       chan struct{}

	mu       sync.Mutex
	applied  []map[int]any // applied[node][index] = command, since the node last started
	history  map[int]any   // first command applied at each index by any node, ever
	gen      []int         // incremented on every restart, so old collectors stop recording
	applyErr string        // first safety violation seen by a collector
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{
		t:          t,
		net:        NewNetwork(),
		nodes:      make([]*Raft, n),
		persisters: make([]*MemoryPersister, n),
		done:       make(chan struct{}),
		applied:    make([]map[int]any, n),
		history:    map[int]any{},
		gen:        make([]int, n),
	}
	for i := range n {
		c.persisters[i] = NewMemoryPersister()
		c.start(i)
	}
	t.Cleanup(func() {
		close(c.done)
		for _, rf := range c.nodes {
			rf.Kill()
		}
	})
	return c
}

// start creates node i from whatever state is in its persister.
func (c *cluster) start(i int) {
	c.mu.Lock()
	c.gen[i]++
	gen := c.gen[i]
	c.applied[i] = map[int]any{}
	c.mu.Unlock()

	ch := make(chan ApplyMsg, 1000)
	rf := New(Config{
		ID:        i,
		NumPeers:  len(c.nodes),
		Transport: c.net.Transport(i),
		Persister: c.persisters[i],
		ApplyCh:   ch,
	})
	c.nodes[i] = rf
	c.net.Register(i, rf)
	go c.collect(i, gen, ch)
}

// crash stops node i and disconnects it. Its saved state is copied into a new
// persister, so anything the dead node's goroutines write afterwards is lost,
// just like writes that never reached disk.
func (c *cluster) crash(i int) {
	c.nodes[i].Kill()
	c.net.SetConnected(i, false)

	state, _ := c.persisters[i].Load()
	fresh := NewMemoryPersister()
	fresh.Save(state)
	c.persisters[i] = fresh
}

// restart brings node i back from its saved state and reconnects it.
func (c *cluster) restart(i int) {
	c.start(i)
	c.net.SetConnected(i, true)
}

// collect records what node i applies and checks that every node applies
// the same command at each index, in order.
func (c *cluster) collect(i, gen int, ch <-chan ApplyMsg) {
	for {
		select {
		case <-c.done:
			return
		case msg := <-ch:
			if !msg.CommandValid {
				continue
			}
			c.mu.Lock()
			if c.gen[i] != gen {
				c.mu.Unlock()
				return
			}
			if _, seen := c.applied[i][msg.CommandIndex-1]; msg.CommandIndex > 1 && !seen && c.applyErr == "" {
				c.applyErr = fmt.Sprintf("node %d applied index %d before index %d", i, msg.CommandIndex, msg.CommandIndex-1)
			}
			if first, ok := c.history[msg.CommandIndex]; !ok {
				c.history[msg.CommandIndex] = msg.Command
			} else if first != msg.Command && c.applyErr == "" {
				c.applyErr = fmt.Sprintf("index %d: node %d applied %v, but %v was applied there before",
					msg.CommandIndex, i, msg.Command, first)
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

func TestPersistBasic(t *testing.T) {
	c := newCluster(t, 3)
	c.one(11, 3)

	// Every node crashes and restarts.
	for i := range 3 {
		c.crash(i)
	}
	for i := range 3 {
		c.restart(i)
	}
	c.one(12, 3)

	// The leader crashes and restarts.
	leader := c.checkOneLeader()
	c.crash(leader)
	c.restart(leader)
	c.one(13, 3)

	// A follower is down while a command commits, then restarts and catches up.
	follower := (c.checkOneLeader() + 1) % 3
	c.crash(follower)
	c.one(14, 2)
	c.restart(follower)
	c.one(15, 3)
}

func TestPersistCommittedEntriesSurviveFullRestart(t *testing.T) {
	c := newCluster(t, 5)
	for i := 1; i <= 10; i++ {
		c.one(i, 5)
	}

	for i := range 5 {
		c.crash(i)
	}
	for i := range 5 {
		c.restart(i)
	}

	// The restarted nodes re-apply their saved log from the start, and the
	// collector fails the test if any index now holds a different command.
	if index := c.one(11, 5); index != 11 {
		t.Fatalf("new command got index %d, want 11 (committed entries were lost)", index)
	}
	for i := 1; i <= 10; i++ {
		if n, cmd := c.nCommitted(i); n != 5 || cmd != i {
			t.Fatalf("index %d: applied by %d nodes with command %v, want 5 nodes with %d", i, n, cmd, i)
		}
	}
}

func TestPersistRepeatedLeaderCrashes(t *testing.T) {
	c := newCluster(t, 5)
	c.one(100, 5)

	for round := 1; round <= 5; round++ {
		leader := c.checkOneLeader()
		// Entries the leader accepts just before crashing may or may not survive.
		c.nodes[leader].Start(1000 + round)
		c.crash(leader)
		c.one(100+round, 4)
		c.restart(leader)
	}
	c.one(200, 5)
}

func TestPersistCrashedMajorityRecovers(t *testing.T) {
	c := newCluster(t, 3)
	c.one(1, 3)

	leader := c.checkOneLeader()
	f1, f2 := (leader+1)%3, (leader+2)%3
	c.crash(f1)
	c.crash(f2)

	// With only the leader alive, nothing can commit.
	index, _, _ := c.nodes[leader].Start(2)
	time.Sleep(2 * ElectionTimeoutMax)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("index %d committed with 2 of 3 nodes down", index)
	}

	c.restart(f1)
	c.restart(f2)
	c.one(3, 3)
}

func TestManyCommands(t *testing.T) {
	c := newCluster(t, 5)
	for i := 1; i <= 50; i++ {
		if index := c.one(i, 5); index != i {
			t.Fatalf("command %d got index %d, want %d", i, index, i)
		}
	}
}
