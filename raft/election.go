package raft

import (
	"math/rand"
	"time"
)

// ElectionTimeout is randomised so split votes resolve quickly (section 5.2).
func ElectionTimeout() time.Duration {
	return time.Duration(150+rand.Intn(150)) * time.Millisecond
}

type VoteReq struct {
	Term         uint64
	Candidate    int
	LastLogIndex uint64
	LastLogTerm  uint64
}

type VoteResp struct {
	Term    uint64
	Granted bool
}

// StartElection bumps the term, votes for itself and returns the request to
// send to every peer.
func (n *Node) StartElection() (VoteReq, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.currentTerm++
	n.role, n.votedFor = Candidate, n.id
	n.votes = map[int]bool{n.id: true}
	if err := n.persist(); err != nil {
		return VoteReq{}, err
	}
	idx, term := n.lastLog()
	return VoteReq{Term: n.currentTerm, Candidate: n.id, LastLogIndex: idx, LastLogTerm: term}, nil
}

// HandleVote implements RequestVote, including the up-to-date check of section 5.4.1.
func (n *Node) HandleVote(q VoteReq) (VoteResp, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if q.Term < n.currentTerm {
		return VoteResp{n.currentTerm, false}, nil
	}
	if q.Term > n.currentTerm {
		n.stepDown(q.Term)
	}
	lastIdx, lastTerm := n.lastLog()
	upToDate := q.LastLogTerm > lastTerm || (q.LastLogTerm == lastTerm && q.LastLogIndex >= lastIdx)
	granted := (n.votedFor == -1 || n.votedFor == q.Candidate) && upToDate
	if granted {
		n.votedFor = q.Candidate
	}
	// the vote must be durable before the reply leaves this node
	return VoteResp{n.currentTerm, granted}, n.persist()
}

// HandleVoteResp counts a reply; it reports true when this node just became leader.
func (n *Node) HandleVoteResp(from int, r VoteResp) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if r.Term > n.currentTerm {
		n.stepDown(r.Term)
		return false, n.persist()
	}
	if n.role != Candidate || r.Term != n.currentTerm || !r.Granted {
		return false, nil
	}
	n.votes[from] = true
	if len(n.votes) > len(n.peers)/2 { // peers includes this node
		n.role = Leader
		return true, nil
	}
	return false, nil
}
