package replication

import (
	"context"
	"errors"
	"fluxKV/internal"
	"fluxKV/replication/proto"
	"fluxKV/utils"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	leaderAddr string
	id         string
	db         *internal.DataStore
}

func NewReplicationClient(leaderADdr, id string, db *internal.DataStore) *Client {
	return &Client{
		leaderAddr: leaderADdr,
		id:         id,
		db:         db,
	}
}

func (rc *Client) run(ctx context.Context) error {
	conn, err := grpc.NewClient(rc.leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	stream, err := proto.NewReplicateServiceClient(conn).ReplicationConnect(ctx)
	if err != nil {
		return err
	}
	cursor := rc.db.Cursor()
	msg := &proto.ReplicationStreamConnectionRequest{
		Id:     rc.id,
		Offset: cursor.Offset, HistoryId: cursor.HistoryID,
	}

	if err := stream.Send(msg); err != nil {
		return err
	}

	utils.Logger.Info("Connected to main server at %s", rc.leaderAddr)

	// Staging belongs to this connection. A failed transfer leaves the last
	// committed dataset and resume cursor intact.
	var snapshot map[string]string
	for {
		cmd, err := stream.Recv()
		if err != nil {
			return err
		}
		if cmd.Snapshot {
			if snapshot == nil {
				snapshot = make(map[string]string)
			}
			switch cmd.Op {
			case proto.Command_SET:
				snapshot[cmd.Key] = cmd.Value
			case proto.Command_SNAPSHOT_END:
				rc.db.InstallSnapshot(snapshot, internal.Cursor{HistoryID: cmd.HistoryId, Offset: cmd.Offset})
				snapshot = nil
			default:
				return fmt.Errorf("unexpected snapshot command %v", cmd.Op)
			}
			continue
		}
		if snapshot != nil {
			return errors.New("incomplete replication snapshot")
		}
		if err := rc.db.ApplyOperation(internal.OperationStructure{
			Operation: cmd.Op, Key: cmd.Key, Value: cmd.Value, Offset: cmd.Offset,
		}); err != nil {
			return err
		}
	}
}
func (rc *Client) Start(ctx context.Context) {
	for {
		if err := rc.run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			utils.Logger.Error("ReplicationClient failed to start: %s", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}
