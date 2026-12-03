package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"fluxKV/configuration"
)

// Cut both directions of the peer network while all client entry points stay up.
type partition struct {
	http.RoundTripper
	local    string
	isolated *atomic.Value
}

func (p partition) RoundTrip(r *http.Request) (*http.Response, error) {
	isolated := p.isolated.Load().(string)
	if p.local == isolated || r.URL.Host == isolated {
		return nil, errors.New("peer link down")
	}
	return p.RoundTripper.RoundTrip(r)
}

func (p partition) CloseIdleConnections() { p.RoundTripper.(*http.Transport).CloseIdleConnections() }

func TestPartitionFailoverAndRecovery(t *testing.T) {
	replicas := 2
	cfg := configuration.Config{ReplicasPerShard: &replicas, ShardCount: 1, DataDir: t.TempDir()}
	var isolated atomic.Value
	isolated.Store("")
	listeners := make([]net.Listener, 3)
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = l
		cfg.Servers = append(cfg.Servers, configuration.Server{ID: fmt.Sprint(i), PeerAddr: l.Addr().String()})
	}
	nodes := make([]*Cluster, 3)
	stop := make([]func(), 3)
	start := func(i int, l net.Listener) {
		n, err := Open(&cfg, &cfg.Servers[i])
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
		n.client.Transport = partition{n.client.Transport, cfg.Servers[i].PeerAddr, &isolated}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); n.Serve(ctx, l) }()
		stop[i] = func() { cancel(); <-done }
	}
	for i, l := range listeners {
		start(i, l)
	}
	t.Cleanup(func() {
		for _, f := range stop {
			if f != nil {
				f()
			}
		}
	})
	exec := func(n int, args ...string) Result {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		r := nodes[n].Execute(ctx, args)
		if r.Error != "" {
			t.Fatalf("%v: %s", args, r.Error)
		}
		return r
	}
	exec(0, "SET", "key", "committed")
	leader := func(exclude int) int {
		t.Helper()
		for i, c := range nodes {
			if i == exclude {
				continue
			}
			_, leaders, _ := c.Stats()
			if slices.Equal(leaders, []int{0}) {
				return i
			}
		}
		t.Fatal("no elected leader")
		return -1
	}
	old := leader(-1)
	other := (old + 1) % 3
	isolated.Store(cfg.Servers[old].PeerAddr)
	// The former leader might still believe it holds office. Probe immediately.
	for _, args := range [][]string{{"SET", "key", "minority"}, {"GET", "key"}} {
		ctx, cancel := context.WithTimeout(t.Context(), 180*time.Millisecond)
		r := nodes[old].Execute(ctx, args)
		cancel()
		if r.Error == "" {
			t.Fatalf("minority served %v: %+v", args, r)
		}
	}
	if r := exec(other, "GET", "key"); r.Value != "committed" {
		t.Fatalf("acknowledged value lost: %+v", r)
	}
	// Force snapshot compaction while the original leader cannot receive updates.
	for i := 0; i <= compactEvery; i++ {
		exec(other, "SET", "key", fmt.Sprint(i))
	}
	isolated.Store("")
	deadline := time.Now().Add(8 * time.Second)
	preferred := nodes[old].preferred[0]
	current := slices.IndexFunc(cfg.Servers, func(s configuration.Server) bool { return s.ID == preferred })
	for {
		g := nodes[old].groups[0]
		g.mu.Lock()
		caught := g.Base > 0 && g.data["key"] == fmt.Sprint(compactEvery)
		g.mu.Unlock()
		_, leaders, _ := nodes[current].Stats()
		if caught && slices.Equal(leaders, []int{0}) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("recovery incomplete, snapshot caught up %v, preferred leader %s reports %v", caught, preferred, leaders)
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop[current]()
	stop[current] = nil
	survivor := (current + 1) % 3
	if r := exec(survivor, "GET", "key"); r.Value != fmt.Sprint(compactEvery) {
		t.Fatalf("leader loss: %+v", r)
	}
	exec(survivor, "SET", "after", "restart")
	// Restart all three using their existing state. No node keeps an in-memory copy.
	for i, f := range stop {
		if f != nil {
			f()
			stop[i] = nil
		}
	}
	for i, s := range cfg.Servers {
		l, err := net.Listen("tcp", s.PeerAddr)
		if err != nil {
			t.Fatal(err)
		}
		start(i, l)
	}
	if r := exec(0, "GET", "after"); r.Value != "restart" {
		t.Fatalf("restart lost acknowledged write: %+v", r)
	}
}

func TestPlacementAndReplicaCount(t *testing.T) {
	count := 1
	cfg := configuration.Config{ShardCount: 64, ReplicasPerShard: &count}
	for _, id := range []string{"a", "b", "c", "d"} {
		cfg.Servers = append(cfg.Servers, configuration.Server{ID: id})
	}
	a := newTopology(&cfg)
	slices.Reverse(cfg.Servers)
	b := newTopology(&cfg)
	count++
	c := newTopology(&cfg)
	leaders := map[string]bool{}
	preferred := map[string]int{}
	for i, group := range a.groups {
		if len(group) != 2 || group[0] == group[1] || !slices.Equal(group, b.groups[i]) || !slices.Equal(group, c.groups[i][:2]) {
			t.Fatalf("inconsistent shard %d: %v %v %v", i, group, b.groups[i], c.groups[i])
		}
		leaders[group[0]] = true
		if a.preferred[i] != b.preferred[i] || !slices.Contains(group, a.preferred[i]) {
			t.Fatalf("inconsistent preferred leader for shard %d: %s, %s", i, a.preferred[i], b.preferred[i])
		}
		preferred[a.preferred[i]]++
	}
	if len(leaders) != 4 {
		t.Fatalf("leader placement %v", leaders)
	}
	for _, s := range cfg.Servers {
		if preferred[s.ID] != 16 {
			t.Fatalf("unbalanced preferred leaders: %v", preferred)
		}
	}
}

func TestLeadershipRebalancesAfterRestart(t *testing.T) {
	replicas := 2
	cfg := configuration.Config{ReplicasPerShard: &replicas, ShardCount: 13, DataDir: t.TempDir()}
	listeners := make([]net.Listener, 3)
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		listeners[i] = l
		cfg.Servers = append(cfg.Servers, configuration.Server{ID: fmt.Sprint(i), PeerAddr: l.Addr().String()})
	}
	nodes := make([]*Cluster, len(listeners))
	start := func(i int, l net.Listener) func() {
		c, err := Open(&cfg, &cfg.Servers[i])
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = c
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); c.Serve(ctx, l) }()
		stop := func() { cancel(); <-done }
		t.Cleanup(stop)
		return stop
	}
	stopFirst := start(0, listeners[0])
	start(1, listeners[1])
	start(2, listeners[2])

	waitForLeaders := func(firstOnline int) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for {
			leaders := make([]string, cfg.ShardCount)
			count := 0
			for _, c := range nodes[firstOnline:] {
				_, local, _ := c.Stats()
				for _, shard := range local {
					leaders[shard] = c.node
					count++
				}
			}
			if count == cfg.ShardCount {
				if firstOnline == 0 && slices.Equal(leaders, nodes[0].preferred) {
					return
				}
				if firstOnline > 0 && !slices.Contains(leaders, "") {
					return
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("leaders %v, preferred %v, first online server %d", leaders, nodes[0].preferred, firstOnline)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitForLeaders(0)
	stopFirst()
	waitForLeaders(1)
	keys := make(map[int]string)
	for i := 0; len(keys) < cfg.ShardCount; i++ {
		key := fmt.Sprintf("key%d", i)
		keys[nodes[1].shard(key)] = key
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	for _, key := range keys {
		if r := nodes[1].Execute(ctx, []string{"SET", key, "during failover"}); r.Error != "" {
			t.Fatal(r.Error)
		}
	}
	l, err := net.Listen("tcp", cfg.Servers[0].PeerAddr)
	if err != nil {
		t.Fatal(err)
	}
	start(0, l)
	waitForLeaders(0)
	ctx, cancel = context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	for _, key := range keys {
		if r := nodes[0].Execute(ctx, []string{"GET", key}); r.Error != "" || !r.Found || r.Value != "during failover" {
			t.Fatalf("read %s after rebalance: %+v", key, r)
		}
	}
}

func TestPreferredLeadersReassignForConstrainedShard(t *testing.T) {
	groups := [][]string{{"a", "b"}, {"c", "d"}, {"a", "c"}, {"a", "c"}}
	preferred := preferredLeaders(groups, []string{"a", "b", "c", "d"})
	seen := make(map[string]bool)
	for shard, node := range preferred {
		if seen[node] || !slices.Contains(groups[shard], node) {
			t.Fatalf("expected one shard per eligible node, got %v", preferred)
		}
		seen[node] = true
	}
}

func TestVoteSurvivesRestartAndRejectsStaleLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shard")
	open := func() *group {
		g, err := newGroup(path, "test", "b", 0, []string{"a", "b", "c"}, "a", nil)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := open()
	appendReq := message{Kind: "append", From: "a", Term: 1, Entries: []entry{{Term: 1, Args: []string{"SET", "k", "v"}}}, Commit: 1}
	if !g.receive(appendReq).OK {
		t.Fatal("initial append failed")
	}
	vote := message{Kind: "pre-vote", From: "c", Term: 9, Prev: 1, PrevTerm: 1}
	if g.receive(vote).OK || g.Term != 1 {
		t.Fatal("pre-vote disrupted active leader")
	}
	vote.Kind = "vote"
	vote.Term = 2
	vote.Prev = 0
	vote.PrevTerm = 0
	if g.receive(vote).OK {
		t.Fatal("voted for stale candidate")
	}
	vote.Prev = 1
	vote.PrevTerm = 1
	if !g.receive(vote).OK {
		t.Fatal("refused eligible candidate")
	}
	g = open()
	vote.From = "a"
	if g.receive(vote).OK {
		t.Fatal("granted a second vote after restart")
	}
	if g.receive(appendReq).OK {
		t.Fatal("accepted append from earlier term")
	}
}

func TestAvailabilityIsPerShard(t *testing.T) {
	// Three nodes with two voters per shard. A node can route keys it does not host.
	replicas := 1
	cfg := configuration.Config{ReplicasPerShard: &replicas, ShardCount: 8, DataDir: t.TempDir()}
	listeners := make([]net.Listener, 3)
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = l
		cfg.Servers = append(cfg.Servers, configuration.Server{ID: fmt.Sprint(i), PeerAddr: l.Addr().String()})
	}
	nodes := make([]*Cluster, 3)
	stops := make([]func(), 3)
	for i, l := range listeners {
		c, err := Open(&cfg, &cfg.Servers[i])
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = c
		ctx, cancel := context.WithCancel(t.Context())

		done := make(chan struct{})
		go func() { defer close(done); c.Serve(ctx, l) }()
		stops[i] = func() { cancel(); <-done }
		t.Cleanup(stops[i])
	}
	var hosted, unhosted string
	for i := 0; i < 1000 && (hosted == "" || unhosted == ""); i++ {
		key := strconv.Itoa(i)
		if nodes[0].groups[nodes[0].shard(key)] != nil {
			hosted = key
		} else {
			unhosted = key
		}
	}
	if hosted == "" || unhosted == "" {
		t.Fatal("expected both local and remote shards")
	}
	for _, key := range []string{hosted, unhosted} {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		r := nodes[0].Execute(ctx, []string{"SET", key, "before"})
		cancel()
		if r.Error != "" {
			t.Fatal(r.Error)
		}
	}
	stops[0]()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if r := nodes[1].Execute(ctx, []string{"SET", unhosted, "after"}); r.Error != "" {
		t.Fatal(r.Error)
	}
	short, end := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer end()
	if r := nodes[1].Execute(short, []string{"GET", hosted}); r.Error == "" {
		t.Fatal("two-voter shard answered after losing quorum")
	}
}
