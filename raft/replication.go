package raft

type AppendReq struct {
	Term, PrevIndex, PrevTerm, LeaderCommit uint64
	Leader                                  int
	Entries                                 []Entry
}

type AppendResp struct {
	Term    uint64
	Success bool
}

// Propose appends a command to the leader's log and returns its index.
func (n *Node) Propose(cmd []byte) (uint64, bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader {
		return 0, false, nil
	}
	idx, _ := n.lastLog()
	n.log = append(n.log, Entry{Term: n.currentTerm, Index: idx + 1, Cmd: cmd})
	return idx + 1, true, n.persist()
}

// HandleAppend implements AppendEntries (Figure 2), snapshot-aware.
func (n *Node) HandleAppend(q AppendReq) (AppendResp, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if q.Term < n.currentTerm {
		return AppendResp{n.currentTerm, false}, nil
	}
	n.stepDown(q.Term) // a current leader exists: candidates and stale leaders step down
	if t, ok := n.termAt(q.PrevIndex); !ok || t != q.PrevTerm {
		return AppendResp{n.currentTerm, false}, n.persist()
	}
	for _, e := range q.Entries {
		if e.Index <= n.snapIndex {
			continue // already covered by the snapshot
		}
		if t, ok := n.termAt(e.Index); ok {
			if t == e.Term {
				continue
			}
			n.log = n.log[:e.Index-n.snapIndex-1] // truncate the conflicting suffix
		}
		n.log = append(n.log, e)
	}
	if q.LeaderCommit > n.commitIndex {
		last, _ := n.lastLog()
		n.commitIndex = min(q.LeaderCommit, last)
	}
	return AppendResp{n.currentTerm, true}, n.persist()
}
