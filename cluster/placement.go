package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"fluxKV/configuration"
	"fmt"
	"sort"
)

type topology struct {
	groups    [][]string
	preferred []string
	peers     map[string]string
	identity  string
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
	t.preferred = preferredLeaders(t.groups, ids)
	return t
}

// Balance leadership within the fixed voter sets. An assigned shard can move
// to another voter to make room for a shard with fewer placement options.
func preferredLeaders(groups [][]string, ids []string) []string {
	preferred := make([]string, len(groups))
	assignedShards := make(map[string][]int, len(ids))
	for shard, members := range groups {
		minLoad := len(groups)
		for _, id := range ids {
			minLoad = min(minLoad, len(assignedShards[id]))
		}
		queue := append([]string(nil), members...)
		incoming := make(map[string]int, len(ids))
		for _, id := range members {
			incoming[id] = shard
		}
		best := members[0]
		for _, id := range members[1:] {
			if len(assignedShards[id]) < len(assignedShards[best]) {
				best = id
			}
		}
		// Follow possible reassignments until reaching the lightest load.
		for i := 0; i < len(queue) && len(assignedShards[best]) > minLoad; i++ {
			id := queue[i]
			for _, assigned := range assignedShards[id] {
				for _, voter := range groups[assigned] {
					if _, seen := incoming[voter]; !seen {
						incoming[voter] = assigned
						queue = append(queue, voter)
						if len(assignedShards[voter]) < len(assignedShards[best]) {
							best = voter
						}
					}
				}
			}
		}
		// Apply the moves in reverse order to free a voter for the new shard.
		for id := best; ; {
			assigned := incoming[id]
			previous := preferred[assigned]
			preferred[assigned] = id
			assignedShards[id] = append(assignedShards[id], assigned)
			if assigned == shard {
				break
			}
			shards := assignedShards[previous]
			for i, candidate := range shards {
				if candidate == assigned {
					assignedShards[previous] = append(shards[:i], shards[i+1:]...)
					break
				}
			}
			id = previous
		}
	}
	return preferred
}

func hash(s string) uint64 { sum := sha256.Sum256([]byte(s)); return binary.BigEndian.Uint64(sum[:8]) }

func (t topology) shard(key string) int { return int(hash(key) % uint64(len(t.groups))) }
