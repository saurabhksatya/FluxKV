package cluster

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"fluxKV/configuration"
)

type Cluster struct {
	topology
	node   string
	groups map[int]*group
	client *http.Client
}

func Open(cfg *configuration.Config, self *configuration.Server) (*Cluster, error) {
	c := &Cluster{topology: newTopology(cfg), node: self.ID, groups: map[int]*group{}, client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}}
	dir := filepath.Join(cfg.DataDir, fmt.Sprintf("%x", self.ID))
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	// A fixed voter set must survive restarts, including on nodes whose new
	// placement would otherwise have no overlap with their previous shards.
	manifest := filepath.Join(dir, "topology")
	contents, err := os.ReadFile(manifest)
	bootstrap := os.IsNotExist(err)
	if !bootstrap {
		if err != nil {
			return nil, err
		}
		if string(contents) != c.identity {
			return nil, errors.New("existing cluster data uses a different voter configuration")
		}
	}
	for id, members := range c.topology.groups {
		if !slices.Contains(members, self.ID) {
			continue
		}
		path := filepath.Join(dir, strconv.Itoa(id)+".gob")
		if !bootstrap {
			if _, err := os.Stat(path); err != nil {
				return nil, fmt.Errorf("existing voter state unavailable: %w", err)
			}
		}
		g, err := newGroup(path, c.identity, self.ID, id, members, c.preferred[id], c.rpc)
		if err != nil {
			return nil, err
		}
		c.groups[id] = g
	}
	if bootstrap {
		if err := writeAtomic(manifest, func(w io.Writer) error { _, err := io.WriteString(w, c.identity); return err }); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Serve starts one peer listener per node, multiplexing all hosted shards.
func (c *Cluster) Serve(ctx context.Context, lis net.Listener) error {
	run, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, g := range c.groups {
		wg.Go(func() { g.run(run) })
	}
	srv := &http.Server{Handler: http.HandlerFunc(c.handle), ReadHeaderTimeout: 3 * time.Second, BaseContext: func(net.Listener) context.Context { return run }}
	stopped := make(chan struct{})
	go func() { <-run.Done(); srv.Shutdown(context.Background()); close(stopped) }()
	err := srv.Serve(lis)
	cancel()
	<-stopped
	wg.Wait()
	c.client.CloseIdleConnections()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func valid(args []string) bool {
	if len(args) < 2 {
		return false
	}
	switch args[0] {
	case "SET":
		return len(args) == 3
	case "GET":
		return len(args) == 2
	case "DEL":
		return true
	}
	return false
}

func (c *Cluster) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" || r.URL.Path != "/shard" {
		http.NotFound(w, r)
		return
	}
	var m message
	if err := gob.NewDecoder(r.Body).Decode(&m); err != nil {
		http.Error(w, "invalid peer message", 400)
		return
	}
	g := c.groups[m.Shard]
	if m.Identity != c.identity || g == nil {
		http.Error(w, "placement mismatch", 409)
		return
	}
	var out reply
	switch m.Kind {
	case "status":
		g.mu.Lock()
		out = reply{Term: g.Term, OK: g.leader && g.failed == nil}
		g.mu.Unlock()
	case "command":
		if !valid(m.Args) || c.shard(m.Args[1]) != m.Shard {
			http.Error(w, "invalid command", 400)
			return
		}
		if m.Args[0] == "DEL" {
			for _, key := range m.Args[2:] {
				if c.shard(key) != m.Shard {
					http.Error(w, "mixed shard", 400)
					return
				}
			}
		}
		res, err := g.propose(r.Context(), m.Args)
		if err != nil && !errors.Is(err, errFollower) {
			res.Error = "TRYAGAIN " + err.Error()
		}
		out = reply{OK: !errors.Is(err, errFollower), Result: res}
	case "pre-vote", "vote", "append", "snapshot":
		if m.Kind == "snapshot" && m.Snapshot == nil {
			http.Error(w, "missing snapshot", 400)
			return
		}
		for _, e := range m.Entries {
			if len(e.Args) > 0 && !valid(e.Args) {
				http.Error(w, "invalid entry", 400)
				return
			}
		}
		out = g.receive(m)
	default:
		http.Error(w, "unknown message", 400)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	gob.NewEncoder(w).Encode(out)
}

func (c *Cluster) rpc(ctx context.Context, peer string, m message) (reply, error) {
	timeout := 450 * time.Millisecond
	if m.Kind == "command" || m.Kind == "snapshot" {
		timeout = 4 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var buf bytes.Buffer
	var out reply
	if err := gob.NewEncoder(&buf).Encode(m); err != nil {
		return out, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "http://"+c.peers[peer]+"/shard", &buf)
	if err != nil {
		return out, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		io.Copy(io.Discard, resp.Body)
		return out, fmt.Errorf("peer returned %s", resp.Status)
	}
	err = gob.NewDecoder(resp.Body).Decode(&out)
	return out, err
}

func (c *Cluster) findLeader(ctx context.Context, id int) string {
	type candidate struct {
		peer string
		r    reply
	}
	peers := c.topology.groups[id]
	ch := make(chan candidate, len(peers))
	for _, p := range peers {
		if p == c.node {
			g := c.groups[id]
			g.mu.Lock()
			ch <- candidate{p, reply{Term: g.Term, OK: g.leader && g.failed == nil}}
			g.mu.Unlock()
		} else {
			go func() {
				r, _ := c.rpc(ctx, p, message{Kind: "status", Identity: c.identity, Shard: id})
				ch <- candidate{p, r}
			}()
		}
	}
	var best candidate
	for range peers {
		v := <-ch
		if v.r.OK && (best.peer == "" || v.r.Term > best.r.Term) {
			best = v
		}
	}
	return best.peer
}

func (c *Cluster) executeShard(ctx context.Context, id int, args []string) Result {
	for ctx.Err() == nil {
		peer := ""
		if local := c.groups[id]; local != nil {
			local.mu.Lock()
			if local.leader && local.failed == nil {
				peer = c.node
			}
			local.mu.Unlock()
		}
		if peer == "" {
			peer = c.findLeader(ctx, id)
		}
		if peer == c.node {
			r, err := c.groups[id].propose(ctx, args)
			if err == nil {
				return r
			}
			if !errors.Is(err, errFollower) {
				return Result{Error: "TRYAGAIN " + err.Error()}
			}
		} else if peer != "" {
			r, err := c.rpc(ctx, peer, message{Kind: "command", Identity: c.identity, Shard: id, Args: args})
			if err != nil {
				return Result{Error: "TRYAGAIN leader unreachable; outcome unknown"}
			}
			if r.OK {
				return r.Result
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(heartbeat):
		}
	}
	return Result{Error: "CLUSTERDOWN shard quorum unavailable"}
}

func (c *Cluster) Execute(ctx context.Context, args []string) Result {
	if !valid(args) {
		return Result{Error: "ERR wrong number of arguments"}
	}
	if args[0] != "DEL" {
		return c.executeShard(ctx, c.shard(args[1]), args)
	}
	byShard := map[int][]string{}
	for _, k := range args[1:] {
		id := c.shard(k)
		byShard[id] = append(byShard[id], k)
	}
	total := 0
	for id, keys := range byShard {
		r := c.executeShard(ctx, id, append([]string{"DEL"}, keys...))
		if r.Error != "" {
			return r
		}
		total += r.Count
	}
	return Result{Count: total}
}

func (c *Cluster) Stats() (keys int, leaders, followers []int) {
	for id, g := range c.groups {
		g.mu.Lock()
		keys += len(g.data)
		if g.leader {
			leaders = append(leaders, id)
		} else {
			followers = append(followers, id)
		}
		g.mu.Unlock()
	}
	slices.Sort(leaders)
	slices.Sort(followers)
	return
}
