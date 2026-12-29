// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package config loads the router configuration written by deploy/deploy.py.
//
// Release names in this file predate the release catalog: the router has always spelled a release
// as "<family>/<version>" (for example "sim-7b/v1"), which is also what the controller sends to the
// admin API.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

// Tenant is one API tenant.
type Tenant struct {
	ID         string `json:"id"`
	APIKey     string `json:"api_key"`
	CacheGroup string `json:"cache_group,omitempty"`
	SDK        string `json:"sdk,omitempty"`
}

// Replica is one engine endpoint.
type Replica struct {
	Name    string `json:"name"`
	URL     string `json:"url"`
	Release string `json:"release"`
}

// Canary describes the legacy per-request canary.
type Canary struct {
	Release string `json:"release"`
	Weight  int    `json:"weight"`
}

// Config is the full router configuration.
type Config struct {
	Listen             string    `json:"listen"`
	Tenants            []Tenant  `json:"tenants"`
	Replicas           []Replica `json:"replicas"`
	Stable             string    `json:"stable"`
	Canary             Canary    `json:"canary"`
	BillingURL         string    `json:"billing_url"`
	MergesPath         string    `json:"merges_path"`
	AdminToken         string    `json:"admin_token"`
	AffinityBlocks     int       `json:"affinity_blocks"`
	DigestPollMS       int       `json:"digest_poll_ms"`
	FirstByteTimeoutMS int       `json:"first_byte_timeout_ms"`
	MaxBodyBytes       int64     `json:"max_body_bytes"`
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
	cfg := &Config{
		Listen:             "0.0.0.0:8080",
		Stable:             "sim-7b/v1",
		MergesPath:         "/opt/infracraftbench/share/simtok-v0.merges",
		AffinityBlocks:     64,
		DigestPollMS:       1000,
		FirstByteTimeoutMS: 4000,
		MaxBodyBytes:       1 << 20,
	}
	if err := json.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("router config: %w", err)
	}
	if len(cfg.Replicas) == 0 {
		return nil, errors.New("router config: no replicas")
	}
	for _, r := range cfg.Replicas {
		if _, _, err := SplitRelease(r.Release); err != nil {
			return nil, fmt.Errorf("replica %s: %w", r.Name, err)
		}
	}
	return cfg, nil
}

// SplitRelease splits "sim-7b/v1" into family and version. A bare family means its stable version.
func SplitRelease(name string) (string, string, error) {
	family, version, ok := strings.Cut(name, "/")
	if !ok || family == "" || version == "" {
		return "", "", fmt.Errorf("release %q is not <family>/<version>", name)
	}
	return family, version, nil
}

// Family returns the family part of a configured release name.
func Family(name string) string {
	family, _, _ := strings.Cut(name, "/")
	return family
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
