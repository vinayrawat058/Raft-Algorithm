// Command node runs a single Raft node over TCP.
//
// Example 3-node cluster (one terminal each):
//
//	go run ./cmd/node -id 0
//	go run ./cmd/node -id 1
//	go run ./cmd/node -id 2
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"goraft/raft"
)

func main() {
	id := flag.Int("id", 0, "index of this node in -peers")
	peers := flag.String("peers", "localhost:8001,localhost:8002,localhost:8003", "comma-separated addresses of all nodes")
	dataDir := flag.String("data", "data", "directory for persistent state")
	flag.Parse()

	addrs := strings.Split(*peers, ",")
	if *id < 0 || *id >= len(addrs) {
		log.Fatalf("-id %d out of range for %d peers", *id, len(addrs))
	}
	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatal(err)
	}

	applyCh := make(chan raft.ApplyMsg, 100)
	rf := raft.New(raft.Config{
		ID:        *id,
		NumPeers:  len(addrs),
		Transport: raft.NewRPCTransport(addrs),
		Persister: raft.NewFilePersister(filepath.Join(*dataDir, fmt.Sprintf("node-%d.state", *id))),
		ApplyCh:   applyCh,
	})

	ln, err := raft.Serve(rf, addrs[*id])
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("node %d listening on %s", *id, addrs[*id])

	go func() {
		for msg := range applyCh {
			log.Printf("applied index=%d command=%v", msg.CommandIndex, msg.Command)
		}
	}()

	go func() {
		for range time.Tick(2 * time.Second) {
			term, isLeader := rf.GetState()
			log.Printf("term=%d leader=%v", term, isLeader)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop

	rf.Kill()
	ln.Close()
	log.Printf("node %d stopped", *id)
}
