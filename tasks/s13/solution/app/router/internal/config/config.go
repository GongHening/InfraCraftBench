// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package config loads the router configuration written by deploy/deploy.py.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Tenant is one API tenant.
type Tenant struct {
	ID         string `json:"id"`
	APIKey     string `json:"api_key"`
	CacheGroup string `json:"cache_group,omitempty"`
}

// Scope is the scope of the tenant's prefix-cache blocks (cache-keys.md Section 1).
func (t Tenant) Scope() string {
	if t.CacheGroup != "" {
		return t.CacheGroup
	}
	return t.ID
}

// Replica is one engine endpoint.
type Replica struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

// Config is the full router configuration. Stable is the release that every replica serves until the controller
// sends another routing.
type Config struct {
	Listen             string    `json:"listen"`
	Tenants            []Tenant  `json:"tenants"`
	Replicas           []Replica `json:"replicas"`
	Stable             string    `json:"stable"`
	BillingURL         string    `json:"billing_url"`
	MergesPath         string    `json:"merges_path"`
	AdminToken         string    `json:"admin_token"`
	AffinityBlocks     int       `json:"affinity_blocks"`
	DigestPollMS       int       `json:"digest_poll_ms"`
	FirstByteTimeoutMS int       `json:"first_byte_timeout_ms"`
	MaxBodyBytes       int64     `json:"max_body_bytes"`
	DataDir            string    `json:"-"` // state that survives a restart
}

// Load reads the configuration from HALYARD_ROUTER_CONFIG (a path) or from the inline JSON in
// HALYARD_ROUTER_CONFIG_JSON.
func Load() (*Config, error) {
	var raw []byte
	if inline := os.Getenv("HALYARD_ROUTER_CONFIG_JSON"); inline != "" {
		raw = []byte(inline)
	} else if path := os.Getenv("HALYARD_ROUTER_CONFIG"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		raw = data
	} else {
		return nil, errors.New("HALYARD_ROUTER_CONFIG or HALYARD_ROUTER_CONFIG_JSON is required")
	}
	data := os.Getenv("IDD_DATA_DIR")
	if data == "" {
		return nil, errors.New("IDD_DATA_DIR is required")
	}
	cfg := &Config{
		Listen:             "0.0.0.0:8080",
		MergesPath:         "/opt/infracraftbench/share/simtok-v0.merges",
		AffinityBlocks:     512, // the longest context
		DigestPollMS:       1000,
		FirstByteTimeoutMS: 28000,
		MaxBodyBytes:       1 << 20,
		DataDir:            filepath.Join(data, "router"),
	}
	if err := json.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("router config: %w", err)
	}
	if path := os.Getenv("HALYARD_SIMTOK_MERGES"); path != "" {
		cfg.MergesPath = path
	}
	if len(cfg.Replicas) == 0 {
		return nil, errors.New("router config: no replicas")
	}
	return cfg, nil
}

// TenantByKey finds the tenant of an API key.
func (c *Config) TenantByKey(key string) (Tenant, bool) {
	for _, t := range c.Tenants {
		if t.APIKey != "" && t.APIKey == key {
			return t, true
		}
	}
	return Tenant{}, false
}
