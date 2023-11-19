package raft

import (
	"encoding/gob"
	"errors"
	"os"
)

type state struct {
	Term      uint64
	VotedFor  int
	Log       []Entry
	SnapIndex uint64
	SnapTerm  uint64
	SnapData  []byte
}

// persist writes term, vote and log atomically (write, fsync, rename).
// It must complete before any RPC response is sent; see Figure 2 of the paper.
// Caller holds mu.
func (n *Node) persist() error {
	if n.path == "" {
		return nil
	}
	tmp := n.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	st := state{n.currentTerm, n.votedFor, n.log, n.snapIndex, n.snapTerm, n.snapData}
	if err := gob.NewEncoder(f).Encode(st); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, n.path)
}

func (n *Node) load() error {
	f, err := os.Open(n.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	var st state
	if err := gob.NewDecoder(f).Decode(&st); err != nil {
		return err
	}
	n.currentTerm, n.votedFor, n.log = st.Term, st.VotedFor, st.Log
	n.snapIndex, n.snapTerm, n.snapData = st.SnapIndex, st.SnapTerm, st.SnapData
	n.commitIndex = st.SnapIndex
	return nil
}
