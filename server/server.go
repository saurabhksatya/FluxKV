package server

import (
	"bufio"
	"context"
	"fluxKV/cluster"
	"fluxKV/commands"
	"fluxKV/configuration"
	"fluxKV/internal"
	"fluxKV/replication"
	"fluxKV/utils"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

type Request struct {
	Conn net.Conn
	Cmd  []string
}
type Server struct {
	cfg      *configuration.Config
	cluster  *cluster.Cluster
	db       *internal.DataStore
	requests chan Request

	self *configuration.Server
}

func NewServer(cfg *configuration.Config, self *configuration.Server) *Server {
	s := &Server{
		requests: make(chan Request, 1024),
		self:     self,
		cfg:      cfg,
	}

	if cfg.ReplicasPerShard != nil {
		return s
	}
	switch self.Role {
	case "main":
		s.db = internal.NewDataStore(true)
		s.db.SetReplicationServer(replication.NewReplicationServer(s.db))
	case "replica":
		s.db = internal.NewDataStore(false)
		s.db.SetReplicationClient(replication.NewReplicationClient(self.MainAddr, self.ID, s.db))
	}

	return s
}

func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)

	for {
		cmd, err := internal.ReadRespCommand(reader)
		if err != nil {
			if err != io.EOF {
				fmt.Println(err)
			}
			return
		}
		if s.cluster != nil {
			s.executeCluster(conn, cmd)
		} else {
			s.requests <- Request{conn, cmd}
		}
	}
}

func (s *Server) execute(req Request) {
	conn := req.Conn
	cmd := req.Cmd

	if len(cmd) == 0 {
		return
	}

	name := strings.ToUpper(cmd[0])

	if commands.IsWriteCommand(name) && s.self.Role == "replica" {
		conn.Write([]byte("-ERR READONLY You can't write against a replica.\r\n"))
		return
	}

	commands.ExecuteCommand(conn, cmd, s.db)
}

func (s *Server) eventLoop() {
	for req := range s.requests {
		s.execute(req)
	}
}

func (s *Server) Listen() error {
	if s.cfg.ReplicasPerShard != nil {
		return s.listenCluster()
	}
	s.db.StartReplication(s.self.GRPCListen)

	addr, err := net.ResolveTCPAddr("tcp", s.self.Listen)
	if err != nil {
		return err
	}

	listener, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return err
	}
	utils.Logger.Info("Listening on %s", addr.String())

	go s.eventLoop()

	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}
		go s.handleConnection(conn)
	}
}

func (s *Server) listenCluster() error {
	peer, err := net.Listen("tcp", s.self.PeerListen)
	if err != nil {
		return err
	}
	defer peer.Close()
	listener, err := net.Listen("tcp", s.self.Listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	s.cluster, err = cluster.Open(s.cfg, s.self)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	peerErr := make(chan error, 1)
	go func() { peerErr <- s.cluster.Serve(ctx, peer); listener.Close() }()
	for {
		conn, err := listener.Accept()
		if err != nil {
			select {
			case e := <-peerErr:
				return e
			default:
				return err
			}
		}
		go s.handleConnection(conn)
	}
}

func (s *Server) executeCluster(conn net.Conn, args []string) {
	if len(args) == 0 {
		fmt.Fprint(conn, "-ERR empty command\r\n")
		return
	}
	args[0] = strings.ToUpper(args[0])
	switch args[0] {
	case "PING":
		fmt.Fprint(conn, "+PONG\r\n")
	case "INFO":
		keys, leaders, followers := s.cluster.Stats()
		commands.WriteInfo(conn, keys, fmt.Sprintf(
			"role:cluster\r\nleader_shards:%d\r\nfollower_shards:%d\r\nleader_shard_ids:%v\r\nfollower_shard_ids:%v\r\n",
			len(leaders), len(followers), leaders, followers))
	case "SET", "GET", "DEL":
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		r := s.cluster.Execute(ctx, args)
		switch {
		case r.Error != "":
			fmt.Fprintf(conn, "-%s\r\n", strings.NewReplacer("\r", " ", "\n", " ").Replace(r.Error))
		case args[0] == "SET":
			fmt.Fprint(conn, "+OK\r\n")
		case args[0] == "DEL":
			fmt.Fprintf(conn, ":%d\r\n", r.Count)
		case !r.Found:
			fmt.Fprint(conn, "$-1\r\n")
		default:
			fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(r.Value), r.Value)
		}
	default:
		fmt.Fprint(conn, "-ERR unknown command\r\n")
	}
}
