// Command kvd is the skeleton of a replicated key-value service on top of raft.
// Only the HTTP surface and node bootstrap exist so far; see README "Known gaps".
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"

	"github.com/Dave-Synthmort/raft-lite/raft"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	id := flag.Int("id", 1, "node id")
	state := flag.String("state", "raft.state", "durable state file")
	flag.Parse()

	node, err := raft.NewNode(*id, []int{1, 2, 3}, *state)
	if err != nil {
		log.Fatal(err)
	}
	http.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		term, role, commit := node.Status()
		fmt.Fprintf(w, "ok term=%d role=%s commit=%d\n", term, role, commit)
	})
	log.Printf("kvd node %d listening on %s", *id, *addr)
	log.Fatal(http.ListenAndServe(*addr, nil))
}
