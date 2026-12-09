package raft

import (
	"fmt"
	"log"
	"os"
)

// Set RAFT_DEBUG=1 to enable debug logs.
var debugEnabled = os.Getenv("RAFT_DEBUG") == "1"

var debugLogger = log.New(os.Stderr, "", log.Ltime|log.Lmicroseconds)

// debugf logs a message prefixed with the node's ID, term and role.
// It must be called with rf.mu held.
func (rf *Raft) debugf(format string, args ...any) {
	if !debugEnabled {
		return
	}
	msg := fmt.Sprintf(format, args...)
	debugLogger.Printf("[node %d | term %d | %-9s] %s", rf.me, rf.currentTerm, rf.role, msg)
}
