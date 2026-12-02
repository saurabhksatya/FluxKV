package replication

import (
	"fluxKV/internal"
	"fluxKV/replication/proto"
	"fluxKV/utils"
	"net"

	"google.golang.org/grpc"
)

type Server struct {
	proto.UnimplementedReplicateServiceServer

	db *internal.DataStore

	grpc *grpc.Server
}

func NewReplicationServer(db *internal.DataStore) *Server {
	return &Server{
		db: db,
	}
}

func (s *Server) ReplicationConnect(stream proto.ReplicateService_ReplicationConnectServer) error {
	data, err := stream.Recv()
	if err != nil {
		return err
	}
	cursor := internal.Cursor{HistoryID: data.HistoryId, Offset: data.Offset}
	utils.Logger.Info("Replica connected: %s with offset %d", data.Id, data.Offset)
	defer utils.Logger.Info("Replica disconnected: %s", data.Id)

	for {
		batch := s.db.ReadReplication(cursor)
		if batch.Snapshot != nil {
			for key, value := range batch.Snapshot {
				if err := stream.Send(&proto.ReplicationStreamConnectionResponse{
					Op: proto.Command_SET, Key: key, Value: value, Snapshot: true, Offset: batch.Cursor.Offset,
				}); err != nil {
					return err
				}
			}
			if err := stream.Send(&proto.ReplicationStreamConnectionResponse{
				Op: proto.Command_SNAPSHOT_END, Snapshot: true, Offset: batch.Cursor.Offset, HistoryId: batch.Cursor.HistoryID,
			}); err != nil {
				return err
			}
		}
		for _, op := range batch.Operations {
			if err := stream.Send(&proto.ReplicationStreamConnectionResponse{
				Op: op.Operation, Key: op.Key, Value: op.Value, Offset: op.Offset,
			}); err != nil {
				return err
			}
		}
		cursor = batch.Cursor
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-batch.Changed:
		}
	}
}
func (s *Server) Start(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	s.grpc = grpc.NewServer()
	proto.RegisterReplicateServiceServer(s.grpc, s)
	utils.Logger.Info("Replication service listening on %s", addr)
	return s.grpc.Serve(lis)
}

func (s *Server) Stop() {
	if s.grpc != nil {
		s.grpc.GracefulStop()
	}
}
