package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fluxKV/configuration"
	"fluxKV/server"
	"gopkg.in/yaml.v3"
)

type scenarioCluster struct {
	nodes     []configuration.Server
	configs   []string
	processes []*exec.Cmd
	links     []*httptest.Server
	mu        sync.Mutex
	isolated  atomic.Int32 // -1 keeps all links open
}

func (c *scenarioCluster) configure(root string, shards int) error {
	c.isolated.Store(-1)
	var reserved []net.Listener
	defer func() {
		for _, l := range reserved {
			l.Close()
		}
	}()
	for i := range 3 {
		var addresses []string
		for range 2 {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				return err
			}
			reserved = append(reserved, l)
			addresses = append(addresses, l.Addr().String())
		}
		c.nodes = append(c.nodes, configuration.Server{ID: fmt.Sprintf("node%d", i), Listen: addresses[0], PeerListen: addresses[1]})
	}
	replicas := 2
	for i := range c.nodes {
		peers := append([]configuration.Server(nil), c.nodes...)
		for j := range peers {
			peers[j].PeerAddr = peers[j].PeerListen
			if i == j {
				continue
			}
			// Every directed peer link has a switch. Cutting links leaves RESP reachable.
			target := &url.URL{Scheme: "http", Host: peers[j].PeerListen}
			proxy := httputil.NewSingleHostReverseProxy(target)
			proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusBadGateway) }
			link := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				isolated := int(c.isolated.Load())
				if isolated == i || isolated == j {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				proxy.ServeHTTP(w, r)
			}))
			c.links = append(c.links, link)
			peers[j].PeerAddr = link.Listener.Addr().String()
		}
		cfg := configuration.Config{Servers: peers, ShardCount: shards, ReplicasPerShard: &replicas, DataDir: root}
		data, err := yaml.Marshal(cfg)
		if err != nil {
			return err
		}
		c.configs[i] = filepath.Join(root, fmt.Sprintf("config%d.yaml", i))
		if err = os.WriteFile(c.configs[i], data, 0600); err != nil {
			return err
		}
	}
	return nil
}

func (c *scenarioCluster) start(i int) error {
	if c.processes[i] != nil {
		return fmt.Errorf("node %d already started", i)
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(exe, "node", c.configs[i], c.nodes[i].ID)
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		return err
	}
	c.processes[i] = cmd
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		if r, err := c.request(i, "PING"); err == nil && r == "+PONG" {
			return nil
		}
		time.Sleep(30 * time.Millisecond)
	}
	return fmt.Errorf("node %d did not start", i)
}

func (c *scenarioCluster) stop(i int) {
	if p := c.processes[i]; p != nil {
		p.Process.Kill()
		p.Wait()
		c.processes[i] = nil
	}
}

// Preserve the RESP type byte so missing keys, empty strings and errors differ.
func (c *scenarioCluster) request(node int, args ...string) (string, error) {
	conn, err := net.DialTimeout("tcp", c.nodes[node].Listen, time.Second)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	if err = conn.SetDeadline(time.Now().Add(7 * time.Second)); err != nil {
		return "", err
	}
	var req strings.Builder
	fmt.Fprintf(&req, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&req, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err = io.WriteString(conn, req.String()); err != nil {
		return "", err
	}
	r := bufio.NewReader(conn)
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(line, "$") || line == "$-1" {
		return line, nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return "", fmt.Errorf("invalid bulk length %q", line)
	}
	data := make([]byte, n+2)
	if _, err = io.ReadFull(r, data); err != nil {
		return "", err
	}
	if string(data[n:]) != "\r\n" {
		return "", fmt.Errorf("invalid bulk terminator")
	}
	return "$" + string(data[:n]), nil
}

func (c *scenarioCluster) api(token string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "forbidden", 403)
			return
		}
		var m struct {
			Node int
			Args []string
		}
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil || m.Node < 0 || m.Node >= len(c.nodes) {
			http.Error(w, "invalid request", 400)
			return
		}
		if r.URL.Path == "/command" {
			if len(m.Args) == 0 {
				http.Error(w, "empty command", 400)
				return
			}
			reply, err := c.request(m.Node, m.Args...)
			if err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
			json.NewEncoder(w).Encode(reply)
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		switch r.URL.Path {
		case "/start":
			if err := c.start(m.Node); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
		case "/stop":
			c.stop(m.Node)
		case "/isolate":
			c.isolated.Store(int32(m.Node))
		case "/heal":
			c.isolated.Store(-1)
		default:
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(204)
	}
}

var modes = []string{"mixed", "hot", "late", "partition", "write"}

const scenarioScript = "loadtest/scenarios.js"

func scenario(ctx context.Context, mode string, serve bool) error {
	script, err := filepath.Abs(scenarioScript)
	if err != nil {
		return err
	}
	if _, err := os.Stat(script); err != nil {
		return fmt.Errorf("run the fixture from the repository root: %w", err)
	}
	var k6 string
	if !serve {
		k6, err = exec.LookPath("k6")
		if err != nil {
			return fmt.Errorf("k6 must be on PATH: %w", err)
		}
	}

	dir, err := os.MkdirTemp("", "fluxkv-k6-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	c := scenarioCluster{configs: make([]string, 3), processes: make([]*exec.Cmd, 3)}
	defer func() {
		for i := range c.processes {
			c.stop(i)
		}
		for _, link := range c.links {
			link.Close()
		}
	}()
	shards := 1
	if mode == "mixed" || mode == "write" {
		shards = 8
	}
	if err = c.configure(dir, shards); err != nil {
		return err
	}
	for i := range c.nodes {
		if mode == "late" && i == 2 {
			continue
		}
		if err = c.start(i); err != nil {
			return err
		}
	}
	token := rand.Text()
	api := httptest.NewServer(c.api(token))
	defer api.Close()
	args := []string{"run", "-e", "SCENARIO=" + mode, "-e", "FIXTURE=" + api.URL, "-e", "FIXTURE_TOKEN=" + token}
	if serve {
		fmt.Println("From the repository root, run:")
		fmt.Println("k6", strings.Join(args, " "), "./"+scenarioScript)
		<-ctx.Done()
		return nil
	}
	cmd := exec.CommandContext(ctx, k6, append(args, script)...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func run() error {
	args := os.Args[1:]
	if len(args) == 3 && args[0] == "node" {
		cfg, err := configuration.Load(args[1])
		if err != nil {
			return err
		}
		node, err := cfg.FindByID(args[2])
		if err != nil {
			return err
		}
		return server.NewServer(cfg, node).Listen()
	}
	serve := len(args) > 0 && args[0] == "serve"
	if serve {
		args = args[1:]
	}
	if len(args) == 0 {
		args = []string{"mixed"}
	}
	if len(args) != 1 || (!slices.Contains(modes, args[0]) && (serve || args[0] != "all")) {
		return fmt.Errorf("usage: fixture [serve] mixed|hot|late|partition|write, or fixture all")
	}
	selected := args
	if args[0] == "all" {
		selected = modes
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	for _, mode := range selected {
		if err := scenario(ctx, mode, serve); err != nil {
			return fmt.Errorf("%s: %w", mode, err)
		}
	}
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
