package internal

import (
	"container/list"
	"crypto/rand"
	"fluxKV/replication/proto"
	"maps"
)

const MAX_OFFSET_LEN = 100

type OperationStructure struct {
	Operation  proto.Command
	Key, Value string
	Offset     uint64
}

// A cursor belongs to one lifetime of the in-memory leader.
type Cursor struct {
	HistoryID string
	Offset    uint64
}

// Accessed under DataStore.mu together with the corresponding keys.
type offsetManager struct {
	cursor  Cursor
	history *list.List
	changed chan struct{}
}

func newOffsetManager(leader bool) offsetManager {
	if !leader {
		return offsetManager{}
	}
	return offsetManager{
		cursor:  Cursor{HistoryID: rand.Text()},
		history: list.New(),
	}
}

func (m *offsetManager) record(op OperationStructure) {
	if m.history == nil {
		return
	}
	m.cursor.Offset++
	op.Offset = m.cursor.Offset
	if m.history.Len() == MAX_OFFSET_LEN {
		m.history.Remove(m.history.Front())
	}
	m.history.PushBack(op)
	if m.changed != nil {
		close(m.changed)
		m.changed = nil
	}
}

type ReplicationBatch struct {
	Cursor     Cursor
	Snapshot   map[string]string
	Operations []OperationStructure
	Changed    <-chan struct{}
}

// ReadReplication copies a consistent batch before any network I/O. Changed
// wakes the stream even if a write arrives before it starts waiting.
func (db *DataStore) ReadReplication(from Cursor) ReplicationBatch {
	db.mu.Lock()
	defer db.mu.Unlock()
	m := &db.offsets
	if m.changed == nil {
		m.changed = make(chan struct{})
	}
	batch := ReplicationBatch{Cursor: m.cursor, Changed: m.changed}
	if from.HistoryID != m.cursor.HistoryID || from.Offset > m.cursor.Offset ||
		m.cursor.Offset-from.Offset > uint64(m.history.Len()) {
		batch.Snapshot = maps.Clone(db.data)
		return batch
	}
	if from.Offset < m.cursor.Offset {
		for e := m.history.Front(); e != nil; e = e.Next() {
			op := e.Value.(OperationStructure)
			if op.Offset > from.Offset {
				batch.Operations = append(batch.Operations, op)
			}
		}
	}
	return batch
}
