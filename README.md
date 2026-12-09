# goraft

A from-scratch implementation of the Raft consensus algorithm in Go.

## Layout

```
raft/
  types.go          Role, LogEntry, ApplyMsg
  rpc.go            RPC argument/reply types and the Transport interface
  raft.go           Node state, constructor, ticker and applier loops
  election.go       RequestVote handler and elections        (stage 1)
  replication.go    AppendEntries handler and replication    (stages 1-2)
  persist.go        Saving/loading state to memory or disk   (stage 3)
  transport_mem.go  In-memory network for tests (supports disconnects)
  transport_rpc.go  TCP transport using net/rpc
  raft_test.go      Cluster tests
kv/                 Key-value store built on Raft            (stage 5)
cmd/node/           Runs one real node over TCP
```

## Stages

- [ ] 1. Leader election: `RequestVote`, `startElection`, heartbeats
- [ ] 2. Log replication: `Start`, `AppendEntries`, `advanceCommitIndex`
- [ ] 3. Persistence and crash recovery
- [ ] 4. Snapshots / log compaction
- [ ] 5. Replicated key-value store

## Commands

```
go test ./...                 # run tests
go test -race ./raft          # run tests with the race detector
go run ./cmd/node -id 0       # start node 0 (run ids 1 and 2 in other terminals)
```

Reference: the extended Raft paper, especially Figure 2.
