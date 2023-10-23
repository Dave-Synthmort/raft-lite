package raft

import (
	"path/filepath"
	"testing"
)

func node(t *testing.T, id int, log ...Entry) *Node {
	t.Helper()
	n, err := NewNode(id, []int{1, 2, 3}, "")
	if err != nil {
		t.Fatal(err)
	}
	n.log = log
	return n
}

func ents(terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Term: t, Index: uint64(i + 1)}
	}
	return out
}

func TestStaleTermRejected(t *testing.T) {
	n := node(t, 1)
	n.currentTerm = 5
	if r, _ := n.HandleAppend(AppendReq{Term: 4}); r.Success {
		t.Fatal("accepted append from stale leader")
	}
}

func TestStaleLeaderStepsDown(t *testing.T) {
	n := node(t, 1)
	n.currentTerm, n.role = 3, Leader
	if _, err := n.HandleAppend(AppendReq{Term: 4, Leader: 2}); err != nil {
		t.Fatal(err)
	}
	if term, role, _ := n.Status(); role != Follower || term != 4 {
		t.Fatalf("got %v in term %d, want follower in term 4", role, term)
	}
}

func TestConflictTruncation(t *testing.T) {
	n := node(t, 1, ents(1, 1, 1)...)
	n.HandleAppend(AppendReq{Term: 2, PrevIndex: 1, PrevTerm: 1, Entries: []Entry{{Term: 2, Index: 2}}})
	if len(n.log) != 2 || n.log[1].Term != 2 {
		t.Fatalf("bad log after truncation: %+v", n.log)
	}
}

func TestVoteRequiresUpToDateLog(t *testing.T) {
	n := node(t, 1, ents(1, 2)...)
	n.currentTerm = 2
	if r, _ := n.HandleVote(VoteReq{Term: 3, Candidate: 2, LastLogIndex: 5, LastLogTerm: 1}); r.Granted {
		t.Fatal("voted for a candidate with an older last term")
	}
	if r, _ := n.HandleVote(VoteReq{Term: 3, Candidate: 3, LastLogIndex: 2, LastLogTerm: 2}); !r.Granted {
		t.Fatal("refused an up-to-date candidate")
	}
	if r, _ := n.HandleVote(VoteReq{Term: 3, Candidate: 2, LastLogIndex: 9, LastLogTerm: 3}); r.Granted {
		t.Fatal("voted twice in one term")
	}
}

func TestElectionMajority(t *testing.T) {
	a, b := node(t, 1), node(t, 2)
	req, _ := a.StartElection()
	resp, _ := b.HandleVote(req)
	if won, _ := a.HandleVoteResp(2, resp); !won {
		t.Fatal("2 of 3 votes should win")
	}
}

func TestAppendAfterSnapshot(t *testing.T) {
	n := node(t, 1, ents(1, 1, 2, 2)...)
	n.commitIndex = 3
	if err := n.Snapshot(3, []byte("state@3")); err != nil {
		t.Fatal(err)
	}
	r, _ := n.HandleAppend(AppendReq{Term: 2, PrevIndex: 4, PrevTerm: 2, Entries: []Entry{{Term: 2, Index: 5}}})
	if !r.Success || len(n.log) != 2 || n.snapIndex != 3 {
		t.Fatalf("append after snapshot failed: ok=%v log=%+v snap=%d", r.Success, n.log, n.snapIndex)
	}
}

func TestInstallSnapshotDiscardsDivergentLog(t *testing.T) {
	n := node(t, 1, ents(1, 1)...)
	if _, err := n.HandleInstallSnapshot(InstallSnapshotReq{Term: 3, LastIndex: 10, LastTerm: 3, Data: []byte("s")}); err != nil {
		t.Fatal(err)
	}
	if idx, term := n.lastLog(); idx != 10 || term != 3 || len(n.log) != 0 {
		t.Fatalf("lastLog = (%d,%d), log = %+v", idx, term, n.log)
	}
}

func TestPersistRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.state")
	n, _ := NewNode(1, []int{1, 2, 3}, path)
	n.log = ents(1, 1, 2)
	if _, err := n.StartElection(); err != nil {
		t.Fatal(err)
	}
	m, err := NewNode(1, []int{1, 2, 3}, path)
	if err != nil {
		t.Fatal(err)
	}
	if m.currentTerm != 1 || m.votedFor != 1 || len(m.log) != 3 {
		t.Fatalf("reloaded term=%d vote=%d log=%d", m.currentTerm, m.votedFor, len(m.log))
	}
}
