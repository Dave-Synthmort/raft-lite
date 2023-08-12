// Package raft is a compact implementation of the Raft consensus algorithm
// (Ongaro & Ousterhout, 2014). Transport is left to the caller: handlers take
// request structs and return responses, which keeps the core easy to test.
package raft

import "sync"

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

type Entry struct {
	Term  uint64
	Index uint64
	Cmd   []byte
}

type Node struct {
	mu    sync.Mutex
	id    int
	peers []int  // every member, including this node
	path  string // where durable state lives; empty = in-memory only

	role        Role
	currentTerm uint64
	votedFor    int
	votes       map[int]bool

	// log[0] has Index snapIndex+1; everything up to snapIndex is in snapData.
	log       []Entry
	snapIndex uint64
	snapTerm  uint64
	snapData  []byte

	commitIndex uint64
}

func NewNode(id int, peers []int, path string) (*Node, error) {
	n := &Node{id: id, peers: peers, path: path, votedFor: -1}
	if path != "" {
		if err := n.load(); err != nil {
			return nil, err
		}
	}
	return n, nil
}

func (n *Node) Status() (term uint64, role Role, commit uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role, n.commitIndex
}

func (n *Node) lastLog() (idx, term uint64) {
	if len(n.log) == 0 {
		return n.snapIndex, n.snapTerm
	}
	e := n.log[len(n.log)-1]
	return e.Index, e.Term
}

// termAt returns the term of the entry at idx, and false if idx is not known
// (beyond the end of the log, or compacted away other than the snapshot point).
func (n *Node) termAt(idx uint64) (uint64, bool) {
	switch {
	case idx == n.snapIndex:
		return n.snapTerm, true
	case idx < n.snapIndex:
		return 0, false
	case idx-n.snapIndex > uint64(len(n.log)):
		return 0, false
	}
	return n.log[idx-n.snapIndex-1].Term, true
}

// stepDown moves to a newer term as a follower. Caller holds mu.
func (n *Node) stepDown(term uint64) {
	if term > n.currentTerm {
		n.currentTerm, n.votedFor = term, -1
	}
	n.role = Follower
}
