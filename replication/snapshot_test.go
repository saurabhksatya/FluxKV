package replication

import (
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"

	"fluxKV/internal"
	"fluxKV/replication/proto"
	"google.golang.org/grpc"
)

type snapshotGate struct {
	proto.ReplicateService_ReplicationConnectServer
	afterFirst func() error
}

func (g *snapshotGate) Send(msg *proto.ReplicationStreamConnectionResponse) error {
	if err := g.ReplicateService_ReplicationConnectServer.Send(msg); err != nil {
		return err
	}
	if g.afterFirst != nil {
		wait := g.afterFirst
		g.afterFirst = nil
		return wait()
	}
	return nil
}

type gatedLeader struct {
	*Server
	paused chan struct{}
	resume chan error
}

func (s *gatedLeader) ReplicationConnect(stream proto.ReplicateService_ReplicationConnectServer) error {
	return s.Server.ReplicationConnect(&snapshotGate{stream, func() error {
		select {
		case s.paused <- struct{}{}:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
		select {
		case err := <-s.resume:
			return err
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}})
}

func TestLateJoinSnapshotAndLiveWrites(t *testing.T) {
	leader := internal.NewDataStore(true)
	for i := 0; i <= internal.MAX_OFFSET_LEN; i++ {
		leader.Set("counter", strconv.Itoa(i))
	}
	leader.Set("removed", "old")
	replica := internal.NewDataStore(false)
	replica.Set("stale", "previous dataset")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service := &gatedLeader{NewReplicationServer(leader), make(chan struct{}), make(chan error)}
	server := grpc.NewServer()
	proto.RegisterReplicateServiceServer(server, service)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	client := NewReplicationClient(listener.Addr().String(), "late", replica)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	connect := func() {
		go func() { done <- client.run(ctx) }()
		select {
		case <-service.paused:
		case err := <-done:
			t.Fatalf("connection ended early: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	connect()
	service.resume <- errors.New("interrupted snapshot")
	if err := <-done; err == nil {
		t.Fatal("expected interrupted stream")
	}
	if _, ok := replica.Get("stale"); !ok || replica.Size() != 1 || replica.Cursor() != (internal.Cursor{}) {
		t.Fatal("partial snapshot changed the committed replica")
	}

	connect()
	leader.Delete("removed")
	leader.Set("counter", "latest")
	service.resume <- nil
	waitForSync := func() {
		t.Helper()
		for replica.Cursor() != leader.Cursor() {
			select {
			case err := <-done:
				t.Fatalf("connection ended early: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
	}
	waitForSync()
	if value, _ := replica.Get("counter"); value != "latest" || replica.Size() != 1 {
		t.Fatalf("after catch-up: size=%d counter=%q", replica.Size(), value)
	}
	leader.Set("live", "yes")
	waitForSync()
	if value, _ := replica.Get("live"); value != "yes" {
		t.Fatal("missing live write")
	}
}
