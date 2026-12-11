# goraft

A from-scratch implementation of the Raft consensus algorithm in Go,
following Figure 2 of the Raft paper.

## What is implemented

| Feature | Paper section | Code |
|---|---|---|
| Node state and RPCs | §5.1, Figure 2 | `raft.go`, `rpc.go`, `types.go` |
| Leader election with randomized timeouts and heartbeats | §5.2 | `election.go`, `replication.go` |
| Voting only for candidates with an up-to-date log | §5.4.1 | `election.go` |
| Log replication and repair of conflicting follower logs | §5.3 | `replication.go` |
| Committing only current-term entries by counting replicas | §5.4.2, Figure 8 | `replication.go` |
| Persistence of `currentTerm`, `votedFor` and the log | Figure 2 | `persist.go` |
| Crash recovery from persisted state | §5.5 | `raft.go`, `persist.go` |

## Layout

```
raft/
  types.go             Role, LogEntry, ApplyMsg
  rpc.go               RPC argument/reply types and the Transport interface
  raft.go              Node state, Start(), ticker and applier loops
  election.go          RequestVote handler and elections
  replication.go       AppendEntries handler, replication and commit rule
  persist.go           Saving/loading state in memory or on disk
  debug.go             debugf helper, enabled with RAFT_DEBUG=1
  transport_mem.go     In-memory network for tests (supports disconnects)
  transport_rpc.go     TCP transport using net/rpc
  raft_test.go         Cluster tests: elections, agreement, failures, crashes
  election_test.go     Unit tests for voting and elections
  replication_test.go  Unit tests for AppendEntries and the commit rule
  persist_test.go      Unit tests for persistence and restarts
cmd/node/              Runs one Raft node over TCP
```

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
Background on details the paper covers only briefly.
