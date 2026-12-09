package raft

import (
	"net"
	"net/rpc"
	"sync"
	"time"
)

// rpcHandler exposes Raft's handlers in the shape net/rpc requires.
type rpcHandler struct {
	rf *Raft
}

func (h *rpcHandler) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	h.rf.RequestVote(args, reply)
	return nil
}

func (h *rpcHandler) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	h.rf.AppendEntries(args, reply)
	return nil
}

// Serve listens for Raft RPCs from other nodes on addr (e.g. "localhost:8001").
func Serve(rf *Raft, addr string) (net.Listener, error) {
	server := rpc.NewServer()
	if err := server.RegisterName("Raft", &rpcHandler{rf: rf}); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	go server.Accept(ln)
	return ln, nil
}

// RPCTransport sends RPCs to real nodes over TCP using net/rpc.
type RPCTransport struct {
	addrs   []string
	mu      sync.Mutex
	clients map[int]*rpc.Client
}

func NewRPCTransport(addrs []string) *RPCTransport {
	return &RPCTransport{addrs: addrs, clients: make(map[int]*rpc.Client)}
}

func (t *RPCTransport) SendRequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	return t.call(peer, "Raft.RequestVote", args, reply)
}

func (t *RPCTransport) SendAppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return t.call(peer, "Raft.AppendEntries", args, reply)
}

func (t *RPCTransport) call(peer int, method string, args, reply any) bool {
	client, err := t.client(peer)
	if err != nil {
		return false
	}
	if err := client.Call(method, args, reply); err != nil {
		t.dropClient(peer, client)
		return false
	}
	return true
}

func (t *RPCTransport) client(peer int) (*rpc.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.clients[peer]; ok {
		return c, nil
	}
	conn, err := net.DialTimeout("tcp", t.addrs[peer], 100*time.Millisecond)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)
	t.clients[peer] = c
	return c, nil
}

func (t *RPCTransport) dropClient(peer int, c *rpc.Client) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clients[peer] == c {
		delete(t.clients, peer)
	}
	c.Close()
}
