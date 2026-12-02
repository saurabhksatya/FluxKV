package configuration

import (
	"fmt"
	"net"
	"os"

	"gopkg.in/yaml.v3"
)

type Server struct {
	ID         string `yaml:"id"`
	Role       string `yaml:"role"`
	Listen     string `yaml:"listen"`
	GRPCListen string `yaml:"grpc_listen"`
	PeerListen string `yaml:"peer_listen"`
	PeerAddr   string `yaml:"peer_addr"`
	MainAddr   string `yaml:"main_addr,omitempty"`
}

type Config struct {
	ShardCount        int      `yaml:"shard_count"`
	ReplicasPerShard  *int     `yaml:"replicas_per_shard"`
	DataDir           string   `yaml:"data_dir"`
	Servers           []Server `yaml:"server"`
	ReplicationFactor int      `yaml:"replication_factor"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}

	if len(cfg.Servers) == 0 {
		return nil, fmt.Errorf("config %s: no servers defined", path)
	}
	if cfg.ReplicasPerShard != nil || cfg.ShardCount != 0 {
		if err := cfg.validateShards(); err != nil {
			return nil, fmt.Errorf("config %s: %w", path, err)
		}
		return &cfg, nil
	}
	if cfg.ReplicationFactor < 1 {
		return nil, fmt.Errorf("config %s: replication_factor must be >= 1", path)
	}
	if len(cfg.Servers) < cfg.ReplicationFactor {
		return nil, fmt.Errorf("config %s: replication_factor %d exceeds number of servers %d", path, cfg.ReplicationFactor, len(cfg.Servers))
	}

	return &cfg, nil
}

func (c *Config) FindByID(id string) (*Server, error) {
	for i := range c.Servers {
		if c.Servers[i].ID == id {
			return &c.Servers[i], nil
		}
	}
	return nil, fmt.Errorf("server %q not found in config", id)
}

func (c *Config) ByRole(role string) []Server {
	var out []Server
	for i := range c.Servers {
		if c.Servers[i].Role == role {
			out = append(out, c.Servers[i])
		}
	}
	return out
}

func (c *Config) validateShards() error {
	if c.ShardCount <= 0 || c.ReplicasPerShard == nil || *c.ReplicasPerShard < 0 || *c.ReplicasPerShard >= len(c.Servers) {
		return fmt.Errorf("positive shard_count and replicas_per_shard between 0 and node count minus one required")
	}
	if c.DataDir == "" {
		c.DataDir = "data"
	}
	ids, peers := map[string]bool{}, map[string]bool{}
	for _, s := range c.Servers {
		if s.ID == "" || ids[s.ID] || peers[s.PeerAddr] {
			return fmt.Errorf("each node needs a unique id and peer_addr")
		}
		for _, addr := range []string{s.PeerAddr, s.Listen, s.PeerListen} {
			if _, _, err := net.SplitHostPort(addr); err != nil {
				return err
			}
		}
		ids[s.ID] = true
		peers[s.PeerAddr] = true
	}
	return nil
}
