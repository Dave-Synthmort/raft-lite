package raft

// Snapshot discards log entries up to and including index, keeping the term
// of the last included entry so AppendEntries consistency checks still work.
func (n *Node) Snapshot(index uint64, data []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	t, ok := n.termAt(index)
	if !ok || index <= n.snapIndex || index > n.commitIndex {
		return nil
	}
	n.log = append([]Entry(nil), n.log[index-n.snapIndex:]...)
	n.snapIndex, n.snapTerm, n.snapData = index, t, data
	return n.persist()
}

type InstallSnapshotReq struct {
	Term, LastIndex, LastTerm uint64
	Leader                    int
	Data                      []byte
}

// HandleInstallSnapshot replaces local state with the leader's snapshot when a
// follower has fallen behind the leader's compacted log.
func (n *Node) HandleInstallSnapshot(q InstallSnapshotReq) (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if q.Term < n.currentTerm {
		return n.currentTerm, nil
	}
	n.stepDown(q.Term)
	if q.LastIndex <= n.snapIndex {
		return n.currentTerm, nil
	}
	if t, ok := n.termAt(q.LastIndex); ok && t == q.LastTerm {
		n.log = append([]Entry(nil), n.log[q.LastIndex-n.snapIndex:]...) // keep the suffix
	} else {
		n.log = nil
	}
	n.snapIndex, n.snapTerm, n.snapData = q.LastIndex, q.LastTerm, q.Data
	n.commitIndex = max(n.commitIndex, q.LastIndex)
	return n.currentTerm, n.persist()
}
