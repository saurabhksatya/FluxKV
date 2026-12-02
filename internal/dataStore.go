package internal

import (
	"context"
	"fluxKV/replication/proto"
	"fluxKV/utils"
	"fmt"
	"sync"
)

type ReplicationServer interface {
	Start(addr string) error
	Stop()
}

type ReplicationClient interface {
	Start(ctx context.Context)
}

type DataStore struct {
	data              map[string]string
	mu                sync.RWMutex
	offsets           offsetManager
	replicationServer ReplicationServer
	replicationClient ReplicationClient
}

func NewDataStore(offsetEnabled bool) *DataStore {
	db := &DataStore{
		data:    make(map[string]string),
		offsets: newOffsetManager(offsetEnabled),
	}

	return db
}

func (db *DataStore) SetReplicationServer(server ReplicationServer) {
	db.replicationServer = server
}

func (db *DataStore) SetReplicationClient(client ReplicationClient) {
	db.replicationClient = client
}

func (db *DataStore) StartReplication(grpcAddr string) {
	if db.replicationServer != nil {
		go func() {
			if err := db.replicationServer.Start(grpcAddr); err != nil {
				utils.Logger.Fatal("%v", err)
			}
		}()
	}

	if db.replicationClient != nil {
		go db.replicationClient.Start(context.Background())
	}
}

func (db *DataStore) Set(key, value string) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.data[key] = value
	db.offsets.record(OperationStructure{Operation: proto.Command_SET, Key: key, Value: value})
}

func (db *DataStore) Get(key string) (string, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	value, ok := db.data[key]
	return value, ok
}

func (db *DataStore) Delete(key string) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	_, exists := db.data[key]
	if exists {
		delete(db.data, key)
		db.offsets.record(OperationStructure{Operation: proto.Command_DEL, Key: key})
	}
	return exists
}

func (db *DataStore) Size() int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return len(db.data)
}

func (db *DataStore) Cursor() Cursor {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.offsets.cursor
}

// InstallSnapshot takes ownership of the completed snapshot.
func (db *DataStore) InstallSnapshot(data map[string]string, cursor Cursor) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.data = data
	db.offsets.cursor = cursor
}

func (db *DataStore) ApplyOperation(op OperationStructure) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if op.Offset != db.offsets.cursor.Offset+1 {
		return fmt.Errorf("received offset %d after %d", op.Offset, db.offsets.cursor.Offset)
	}
	switch op.Operation {
	case proto.Command_SET:
		db.data[op.Key] = op.Value
	case proto.Command_DEL:
		delete(db.data, op.Key)
	default:
		return fmt.Errorf("unknown replication operation %v", op.Operation)
	}
	db.offsets.cursor.Offset = op.Offset
	return nil
}
