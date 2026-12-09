package raft

import (
	"math/rand/v2"
	"sync"
	"time"
)

// Network is an in-memory network for tests. Nodes can be disconnected
// to simulate crashes and network partitions.
type Network struct {
	mu           sync.Mutex
	nodes        map[int]*Raft
	disconnected map[int]bool
}

func NewNetwork() *Network {
	return &Network{
		nodes:        make(map[int]*Raft),
		disconnected: make(map[int]bool),
	}
}

func (n *Network) Register(id int, rf *Raft) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[id] = rf
}

func (n *Network) SetConnected(id int, connected bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.disconnected[id] = !connected
}

func (n *Network) IsConnected(id int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return !n.disconnected[id]
}

// Transport returns the Transport that node `from` uses to send RPCs.
func (n *Network) Transport(from int) Transport {
	return &memTransport{net: n, from: from}
}

func (n *Network) route(from, to int) (*Raft, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	target, ok := n.nodes[to]
	if !ok || n.disconnected[from] || n.disconnected[to] || target.killed() {
		return nil, false
	}
	return target, true
}

type memTransport struct {
	net  *Network
	from int
}

func randomDelay() {
	time.Sleep(rand.N(5 * time.Millisecond))
}

func (t *memTransport) SendRequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	randomDelay()
	target, ok := t.net.route(t.from, peer)
	if !ok {
		return false
	}
	target.RequestVote(args, reply)
	return true
}

func (t *memTransport) SendAppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	randomDelay()
	target, ok := t.net.route(t.from, peer)
	if !ok {
		return false
	}
	target.AppendEntries(args, reply)
	return true
}
