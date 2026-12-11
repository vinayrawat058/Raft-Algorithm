package raft

// RequestVoteArgs is sent by candidates to gather votes (Figure 2 of the paper).
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader to replicate log entries.
// With no entries it acts as a heartbeat.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool

	// On a log mismatch, these let the leader skip a whole conflicting term
	// at once instead of backing up one entry per round trip (end of §5.3).
	// ConflictTerm is -1 if the follower's log is too short.
	ConflictTerm  int
	ConflictIndex int
}

// Transport sends RPCs to other nodes, identified by index 0..n-1.
// Each method returns false if the peer could not be reached.
type Transport interface {
	SendRequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool
	SendAppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool
}
