package cluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

const (
	heartbeat    = 80 * time.Millisecond
	electionMin  = 600 * time.Millisecond
	compactEvery = 100
)

type Result struct {
	Value string
	Found bool
	Count int
	Error string
}
type message struct {
	Kind, Identity, From         string
	Shard                        int
	Term, Prev, PrevTerm, Commit uint64
	Handoff                      bool
	Entries                      []entry
	Snapshot                     map[string]string
	Args                         []string
}
type reply struct {
	Term, Match uint64
	OK          bool
	Result      Result
}
type callFunc func(context.Context, string, message) (reply, error)

type group struct {
	workers sync.WaitGroup
	mu      sync.Mutex
	diskState
	path        string
	members     []string
	preferred   string
	call        callFunc
	data        map[string]string
	leader      bool
	deadline    time.Time
	votes       int
	round       uint64
	lastContact time.Time
	next, match map[string]uint64
	seen        map[string]time.Time
	elected     time.Time
	pending     map[uint64]chan Result
	wake        map[string]chan struct{}
	failed      error

	handoffOffered bool
	handoffVoting  bool
	nextHandoff    time.Time
}

func newGroup(path, identity, node string, id int, members []string, preferred string, call callFunc) (*group, error) {
	d, err := load(path, identity, node, id)
	if err != nil {
		return nil, err
	}
	g := &group{diskState: d, path: path, members: members, preferred: preferred, call: call, data: maps.Clone(d.Data), pending: make(map[uint64]chan Result), wake: make(map[string]chan struct{})}
	for i := d.Base + 1; i <= d.Commit; i++ {
		apply(g.data, d.Log[i-d.Base-1].Args)
	}
	for _, peer := range members {
		if peer != node {
			g.wake[peer] = make(chan struct{}, 1)
		}
	}
	g.reset()
	if preferred == node {
		g.deadline = time.Now().Add(electionMin / 2)
	}
	return g, nil
}

func apply(data map[string]string, args []string) Result {
	if len(args) == 0 {
		return Result{}
	}
	switch args[0] {
	case "SET":
		data[args[1]] = args[2]
	case "GET":
		v, ok := data[args[1]]
		return Result{Value: v, Found: ok}
	case "DEL":
		n := 0
		for _, k := range args[1:] {
			if _, ok := data[k]; ok {
				delete(data, k)
				n++
			}
		}
		return Result{Count: n}
	}
	return Result{}
}

func (g *group) reset() {
	g.deadline = time.Now().Add(electionMin + time.Duration(rand.Int64N(int64(electionMin))))
}

func (g *group) persist() bool {
	if err := save(g.path, &g.diskState); err != nil {
		g.failed = err
		g.stepDown()
		return false
	}
	return true
}

func (g *group) stepDown() {
	g.leader = false
	g.votes = 0
	g.handoffOffered = false
	g.handoffVoting = false
	for i, ch := range g.pending {
		ch <- Result{Error: "TRYAGAIN leadership changed; outcome unknown"}
		delete(g.pending, i)
	}
}

func (g *group) observe(term uint64) bool {
	if term <= g.Term {
		return true
	}
	g.stepDown()
	g.Term = term
	g.Vote = ""
	return g.persist()
}

func (g *group) msg(kind string) message {
	return message{Kind: kind, From: g.Node, Identity: g.Identity, Shard: g.Shard, Term: g.Term}
}

func (g *group) signal() {
	for _, ch := range g.wake {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (g *group) quorum() int { return len(g.members)/2 + 1 }

func (g *group) tick(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failed != nil {
		return
	}
	if g.leader {
		if time.Since(g.elected) > 2*electionMin {
			active := 1
			for _, t := range g.seen {
				if time.Since(t) < 2*electionMin {
					active++
				}
			}
			if active < g.quorum() {
				g.stepDown()
				g.reset()
			}
		}
		return
	}
	if time.Now().Before(g.deadline) {
		if g.handoffOffered && time.Since(g.lastContact) < electionMin && time.Now().After(g.nextHandoff) {
			g.nextHandoff = time.Now().Add(2 * electionMin)
			g.campaign(ctx, true, true)
		}
		return
	}
	g.campaign(ctx, true, false)
}

// Check for a possible majority before increasing the durable term. An
// isolated voter cannot repeatedly disrupt a working majority when it returns.
func (g *group) campaign(ctx context.Context, preVote, handoff bool) {
	g.reset()
	g.round++
	round := g.round
	g.votes = 1
	g.handoffVoting = handoff
	req := g.msg("pre-vote")
	req.Handoff = handoff
	if !preVote {
		g.Term++
		g.Vote = g.Node
		if !g.persist() {
			return
		}
		req = g.msg("vote")
	}
	if g.quorum() == 1 {
		if preVote {
			g.campaign(ctx, false, false)
		} else {
			g.win()
		}
		return
	}
	req.Prev = g.last()
	req.PrevTerm = g.termAt(req.Prev)
	for _, peer := range g.members {
		if peer != g.Node {
			g.workers.Go(func() { g.askVote(ctx, peer, req, round) })
		}
	}
}

func (g *group) askVote(ctx context.Context, peer string, req message, round uint64) {
	r, err := g.call(ctx, peer, req)
	if err != nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failed != nil || !g.observe(r.Term) || g.Term != req.Term || g.round != round || g.votes == 0 || !r.OK {
		return
	}
	if req.Handoff && (!g.handoffOffered || time.Since(g.lastContact) >= electionMin) {
		return
	}
	g.votes++
	if g.votes >= g.quorum() {
		if req.Kind == "pre-vote" {
			g.campaign(ctx, false, false)
		} else {
			g.win()
		}
	}
}
func (g *group) win() {
	g.votes = 0
	g.leader = true
	g.elected = time.Now()
	g.next = map[string]uint64{}
	g.match = map[string]uint64{}
	g.seen = map[string]time.Time{}
	for _, p := range g.members {
		g.next[p] = g.last() + 1
	}
	// Commit an entry in this term before counting older entries as committed.
	g.Log = append(g.Log, entry{Term: g.Term})
	if g.persist() {
		g.advance()
		g.signal()
	}
}

func (g *group) advance() {
	matches := make([]uint64, 0, len(g.members))
	for _, p := range g.members {
		if p == g.Node {
			matches = append(matches, g.last())
		} else {
			matches = append(matches, g.match[p])
		}
	}
	slices.Sort(matches)
	index := matches[len(matches)-g.quorum()]
	if index > g.Commit && g.termAt(index) == g.Term {
		g.commitTo(index)
		g.signal()
	}
}

func (g *group) commitTo(index uint64) {
	results := make(map[uint64]Result)
	for i := g.Commit + 1; i <= index; i++ {
		res := apply(g.data, g.Log[i-g.Base-1].Args)
		if g.pending[i] != nil {
			results[i] = res
		}
	}
	g.Commit = index
	if index-g.Base >= compactEvery {
		term := g.termAt(index)
		g.Log = slices.Clone(g.Log[index-g.Base:])
		g.Base = index
		g.BaseTerm = term
		g.Data = maps.Clone(g.data)
	}
	if !g.persist() {
		return
	}
	for i, res := range results {
		g.pending[i] <- res
		delete(g.pending, i)
	}
}

func (g *group) receive(m message) reply {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failed != nil || !slices.Contains(g.members, m.From) || m.Term < g.Term {
		return reply{Term: g.Term}
	}
	last := g.last()
	lastTerm := g.termAt(last)
	upToDate := m.PrevTerm > lastTerm || m.PrevTerm == lastTerm && m.Prev >= last
	if m.Kind == "pre-vote" {
		handoff := m.Handoff && m.From == g.preferred && m.Term == g.Term
		return reply{Term: g.Term, OK: upToDate && (handoff || !g.leader && time.Since(g.lastContact) >= electionMin)}
	}
	if !g.observe(m.Term) {
		return reply{Term: g.Term}
	}
	r := reply{Term: g.Term}
	switch m.Kind {
	case "vote":
		if (g.Vote == "" || g.Vote == m.From) && upToDate {
			g.Vote = m.From
			g.reset()
			r.OK = g.persist()
		}
	case "append", "snapshot":
		g.lastContact = time.Now()
		// Keep a handoff pre-vote running while the current leader replicates.
		// Observing a higher term cancels it in observe.
		if !g.handoffVoting {
			g.stepDown()
		}
		g.handoffOffered = false
		g.reset()
		if m.Kind == "snapshot" {
			if m.Prev > g.Commit {
				var suffix []entry
				if m.Prev <= g.last() && g.termAt(m.Prev) == m.PrevTerm {
					suffix = slices.Clone(g.Log[m.Prev-g.Base:])
				}
				g.Base = m.Prev
				g.BaseTerm = m.PrevTerm
				g.Commit = m.Prev
				g.Log = suffix
				g.Data = m.Snapshot
				g.data = maps.Clone(m.Snapshot)
				if !g.persist() {
					return r
				}
			}
			r.OK = true
			r.Match = m.Prev
			return r
		}
		if m.Prev < g.Base {
			r.Match = g.Base
			return r
		}
		if m.Prev > g.last() {
			r.Match = g.last()
			return r
		}
		if g.termAt(m.Prev) != m.PrevTerm {
			if m.Prev > 0 {
				r.Match = m.Prev - 1
			}
			return r
		}
		dirty := false
		for n, e := range m.Entries {
			i := m.Prev + 1 + uint64(n)
			if i <= g.last() && g.termAt(i) == e.Term {
				continue
			}
			if i <= g.Commit {
				return r
			}
			g.Log = append(g.Log[:i-g.Base-1], m.Entries[n:]...)
			dirty = true
			break
		}
		r.Match = m.Prev + uint64(len(m.Entries))
		if commit := min(r.Match, m.Commit); commit > g.Commit {
			g.commitTo(commit)
		} else if dirty {
			g.persist()
		}
		r.OK = g.failed == nil
		g.handoffOffered = r.OK && m.Handoff && g.Node == g.preferred && m.From != g.Node && r.Match == g.last()
	}
	return r
}

func (g *group) replicate(ctx context.Context, peer string) {
	g.mu.Lock()
	if !g.leader || g.failed != nil {
		g.mu.Unlock()
		return
	}
	req := g.msg("append")
	next := g.next[peer]
	if next <= g.Base {
		req.Kind = "snapshot"
		req.Prev = g.Base
		req.PrevTerm = g.BaseTerm
		req.Snapshot = g.Data
	} else {
		req.Prev = next - 1
		req.PrevTerm = g.termAt(req.Prev)
		end := min(g.last(), req.Prev+64)
		req.Entries = slices.Clone(g.Log[req.Prev-g.Base : end-g.Base])
		req.Commit = g.Commit
		// Offer leadership once the replacement has had time to stabilize
		// and this append brings the preferred voter up to the end of the log.
		req.Handoff = peer == g.preferred && end == g.last() && time.Since(g.elected) >= electionMin
	}
	g.mu.Unlock()
	r, err := g.call(ctx, peer, req)
	if err != nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failed != nil || !g.observe(r.Term) || !g.leader || g.Term != req.Term {
		return
	}
	if r.OK {
		g.seen[peer] = time.Now()
		g.match[peer] = r.Match
		g.next[peer] = r.Match + 1
		g.advance()
	} else {
		g.next[peer] = min(r.Match+1, g.last()+1)
	}
	if g.next[peer] <= g.last() {
		select {
		case g.wake[peer] <- struct{}{}:
		default:
		}
	}
}

func (g *group) run(ctx context.Context) {
	defer g.workers.Wait()
	for peer, ch := range g.wake {
		g.workers.Go(func() {
			t := time.NewTicker(heartbeat)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ch:
				case <-t.C:
				}
				g.replicate(ctx, peer)
			}
		})
	}
	t := time.NewTicker(heartbeat / 2)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			g.tick(ctx)
		}
	}
}

func (g *group) propose(ctx context.Context, args []string) (Result, error) {
	g.mu.Lock()
	if g.failed != nil {
		g.mu.Unlock()
		return Result{}, fmt.Errorf("shard storage failed: %w", g.failed)
	}
	if !g.leader {
		g.mu.Unlock()
		return Result{}, errFollower
	}
	i := g.last() + 1
	ch := make(chan Result, 1)
	g.pending[i] = ch
	g.Log = append(g.Log, entry{Term: g.Term, Args: args})
	if g.persist() {
		g.advance()
		g.signal()
	}
	g.mu.Unlock()
	select {
	case r := <-ch:
		return r, nil
	case <-ctx.Done():
		g.mu.Lock()
		if g.pending[i] == ch {
			delete(g.pending, i)
		}
		g.mu.Unlock()
		return Result{}, errors.New("quorum timeout; outcome unknown")
	}
}

var errFollower = errors.New("not shard leader")
