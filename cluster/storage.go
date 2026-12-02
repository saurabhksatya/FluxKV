package cluster

import (
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// State is written as one unit before granting a vote or acknowledging an
// append. Base and Data describe the same committed snapshot.
type diskState struct {
	Identity, Node               string
	Shard                        int
	Term, Base, BaseTerm, Commit uint64
	Vote                         string
	Data                         map[string]string
	Log                          []entry
}
type entry struct {
	Term uint64
	Args []string
}

func (s *diskState) last() uint64 { return s.Base + uint64(len(s.Log)) }

func (s *diskState) termAt(i uint64) uint64 {
	if i == s.Base {
		return s.BaseTerm
	}
	return s.Log[i-s.Base-1].Term
}

func load(path, identity, node string, shard int) (diskState, error) {
	s := diskState{Identity: identity, Node: node, Shard: shard, Data: map[string]string{}}
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return s, save(path, &s)
	}
	if err != nil {
		return s, err
	}
	defer f.Close()
	if err = gob.NewDecoder(f).Decode(&s); err != nil {
		return s, err
	}
	if s.Identity != identity || s.Node != node || s.Shard != shard || s.Commit < s.Base || s.Commit > s.last() {
		return s, fmt.Errorf("incompatible shard state at %s", path)
	}
	return s, nil
}

func save(path string, state *diskState) error {
	return writeAtomic(path, func(w io.Writer) error { return gob.NewEncoder(w).Encode(state) })
}

func writeAtomic(path string, write func(io.Writer) error) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".shard-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = write(f); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return replace(f.Name(), path)
}
