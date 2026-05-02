// Package fleet implements the provision / verify / backup / restore /
// failover-check operations over a Runner.
package fleet

import (
	"encoding/json"
	"fmt"
	"os"
)

// Node is one PostgreSQL container in the fleet.
type Node struct {
	Name string `json:"name"`
	Role string `json:"role"` // "primary" or "replica"
	Port int    `json:"port"` // host port mapped to 5432
}

// Config describes a cluster.
type Config struct {
	Cluster     string `json:"cluster"`
	Image       string `json:"image"`
	BackupDir   string `json:"backup_dir"`
	PasswordEnv string `json:"password_env"`
	Nodes       []Node `json:"nodes"`
}

// Load reads a fleet config file.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

func (c *Config) Primary() Node {
	for _, n := range c.Nodes {
		if n.Role == "primary" {
			return n
		}
	}
	return Node{}
}

func (c *Config) Replicas() []Node {
	var out []Node
	for _, n := range c.Nodes {
		if n.Role == "replica" {
			out = append(out, n)
		}
	}
	return out
}

func (c *Config) Network() string { return "pgfleet-" + c.Cluster }
