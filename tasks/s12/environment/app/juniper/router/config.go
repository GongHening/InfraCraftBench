// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// Tenant is one API key holder from the deployment inventory.
type Tenant struct {
	ID     string `json:"id"`
	APIKey string `json:"api_key"`
}

// EngineRef names the engine of one device node.
type EngineRef struct {
	Node string `json:"node"`
	URL  string `json:"url"`
}

// Config is written by deploy/deploy.py into JUNIPER_ROUTER_CONFIG.
type Config struct {
	Listen           string      `json:"listen"`
	Tenants          []Tenant    `json:"tenants"`
	Engines          []EngineRef `json:"engines"`
	RegistryURL      string      `json:"registry_url"`
	SnapshotTTLMs    int         `json:"snapshot_ttl_ms"`
	BackendTimeoutMs int         `json:"backend_timeout_ms"`
	MaxAttempts      int         `json:"max_attempts"`
}

func loadConfig() (Config, error) {
	raw := os.Getenv("JUNIPER_ROUTER_CONFIG")
	if raw == "" {
		return Config{}, errors.New("JUNIPER_ROUTER_CONFIG is required")
	}
	var cfg Config
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return Config{}, fmt.Errorf("JUNIPER_ROUTER_CONFIG: %w", err)
	}
	if cfg.Listen == "" {
		cfg.Listen = "0.0.0.0:8080"
	}
	if cfg.SnapshotTTLMs <= 0 {
		cfg.SnapshotTTLMs = 60000
	}
	if cfg.BackendTimeoutMs <= 0 {
		cfg.BackendTimeoutMs = 120000
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if len(cfg.Engines) == 0 || len(cfg.Tenants) == 0 || cfg.RegistryURL == "" {
		return Config{}, errors.New("engines, tenants and registry_url are required")
	}
	return cfg, nil
}

func (c Config) snapshotTTL() time.Duration {
	return time.Duration(c.SnapshotTTLMs) * time.Millisecond
}

func (c Config) backendTimeout() time.Duration {
	return time.Duration(c.BackendTimeoutMs) * time.Millisecond
}
