# goraft

A from-scratch implementation of the Raft consensus algorithm in Go.

## Layout

```
raft/
  types.go             Role, LogEntry, ApplyMsg
  rpc.go               RPC argument/reply types and the Transport interface
  raft.go              Node state, constructor, ticker and applier loops
  debug.go             debugf helper, enabled with RAFT_DEBUG=1
  election.go          RequestVote handler and elections        (stage 1)
  replication.go       AppendEntries handler and replication    (stages 1-2)
  persist.go           Saving/loading state to memory or disk   (stage 3)
  transport_mem.go     In-memory network for tests (supports disconnects)
  transport_rpc.go     TCP transport using net/rpc
  raft_test.go         Cluster tests (elections, failures, partitions)
  election_test.go     Unit tests for voting and elections
  replication_test.go  Unit tests for AppendEntries and heartbeats
kv/                    Key-value store built on Raft            (stage 5)
cmd/node/              Runs one real node over TCP
```

## Stages

- [x] 1. Leader election: `RequestVote`, `startElection`, heartbeats
- [x] 2. Log replication: `Start`, `AppendEntries`, `advanceCommitIndex`
- [ ] 3. Persistence and crash recovery
- [ ] 4. Snapshots / log compaction
- [ ] 5. Replicated key-value store

## Commands

```
go test ./...                 # run tests
go test -race ./raft          # race detector (needs CGO_ENABLED=1 and a C compiler)
go run ./cmd/node -id 0       # start node 0 (run ids 1 and 2 in other terminals)
```

Set `RAFT_DEBUG=1` to print debug logs with each node's ID, term and role
(PowerShell: `$env:RAFT_DEBUG=1; go test -v ./raft`).

## References

**Primary:** Diego Ongaro and John Ousterhout,
[In Search of an Understandable Consensus Algorithm (Extended Version)](https://raft.github.io/raft.pdf),
USENIX ATC 2014 ([conference page](https://www.usenix.org/conference/atc14/technical-sessions/presentation/ongaro)).
This implementation follows this paper, with Figure 2 as the specification.

**Secondary:** Diego Ongaro,
[Consensus: Bridging Theory and Practice](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf),
PhD dissertation, Stanford University, 2014.
Used only where the paper is brief, mainly client interaction (stage 5).

| Stage | Paper section |
|---|---|
| Node state and RPCs | §5.1, Figure 2 |
| 1. Leader election | §5.2, §5.4.1 |
| 2. Log replication | §5.3, §5.4.2 |
| 3. Persistence | Figure 2 ("Persistent state") |
| 4. Snapshots | §7 |
| 5. Key-value store | §8, dissertation ch. 6 |
