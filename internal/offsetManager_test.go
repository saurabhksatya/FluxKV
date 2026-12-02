package internal

import (
	"strconv"
	"testing"
)

func TestReplicationHistoryBoundary(t *testing.T) {
	db := NewDataStore(true)
	start := db.Cursor()
	db.Set("k", "0")
	boundary := db.Cursor()
	for i := 1; i <= MAX_OFFSET_LEN; i++ {
		db.Set("k", strconv.Itoa(i))
	}
	replay := db.ReadReplication(boundary)
	if replay.Snapshot != nil || len(replay.Operations) != MAX_OFFSET_LEN {
		t.Fatal("expected complete retained history")
	}
	for i, op := range replay.Operations {
		if op.Offset != boundary.Offset+uint64(i)+1 || op.Value != strconv.Itoa(i+1) {
			t.Fatalf("unexpected replay operation %+v", op)
		}
	}
	if snapshot := db.ReadReplication(start).Snapshot; snapshot["k"] != strconv.Itoa(MAX_OFFSET_LEN) {
		t.Fatal("missing snapshot for expired offset")
	}
	restarted := NewDataStore(true)
	if batch := restarted.ReadReplication(start); batch.Snapshot == nil || len(batch.Snapshot) != 0 {
		t.Fatal("expected empty replacement snapshot after leader restart")
	}
}
