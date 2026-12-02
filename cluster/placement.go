package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"fluxKV/configuration"
	"fmt"
	"sort"
)

type topology struct {
	groups   [][]string
	peers    map[string]string
	identity string
}

func newTopology(cfg *configuration.Config) topology {
	t := topology{groups: make([][]string, cfg.ShardCount), peers: make(map[string]string)}
	ids := make([]string, 0, len(cfg.Servers))
	for _, s := range cfg.Servers {
		ids = append(ids, s.ID)
		t.peers[s.ID] = s.PeerAddr
	}
	sort.Strings(ids)
	// Pin the voter identities and hash scheme for the life of the data.
	h := sha256.New()
	fmt.Fprintf(h, "fluxkv-v1/%d/%d/", cfg.ShardCount, *cfg.ReplicasPerShard)
	for _, id := range ids {
		fmt.Fprintf(h, "%d:%s", len(id), id)
	}
	t.identity = fmt.Sprintf("%x", h.Sum(nil))
	for shard := range t.groups {
		scores := make(map[string]uint64, len(ids))
		for _, id := range ids {
			scores[id] = hash(fmt.Sprintf("%d/%s", shard, id))
		}
		sort.Slice(ids, func(i, j int) bool {
			a, b := ids[i], ids[j]
			if scores[a] == scores[b] {
				return a < b
			}
			return scores[a] > scores[b]
		})
		t.groups[shard] = append([]string(nil), ids[:1+*cfg.ReplicasPerShard]...)
	}
	return t
}

func hash(s string) uint64 { sum := sha256.Sum256([]byte(s)); return binary.BigEndian.Uint64(sum[:8]) }

func (t topology) shard(key string) int { return int(hash(key) % uint64(len(t.groups))) }
