package raft

// Role is the current role of a Raft node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry is a single command in the replicated log.
type LogEntry struct {
	Term    int
	Command any
}

// ApplyMsg is sent on the apply channel once a log entry is committed,
// so the service on top of Raft (e.g. a key-value store) can execute it.
type ApplyMsg struct {
	CommandValid bool
	Command      any
	CommandIndex int
}
