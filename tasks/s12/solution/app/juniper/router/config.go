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
	BackendTimeoutMs int         `json:"backend_timeout_ms"`
	SlotWaitMs       int         `json:"slot_wait_ms"`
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
	if cfg.BackendTimeoutMs <= 0 {
		cfg.BackendTimeoutMs = 120000
	}
	if cfg.SlotWaitMs <= 0 {
		cfg.SlotWaitMs = 20000
	}
	if len(cfg.Engines) == 0 || len(cfg.Tenants) == 0 || cfg.RegistryURL == "" {
		return Config{}, errors.New("engines, tenants and registry_url are required")
	}
	return cfg, nil
}

// backendTimeout limits a request from its admission to the end of its output.
func (c Config) backendTimeout() time.Duration {
	return time.Duration(c.BackendTimeoutMs) * time.Millisecond
}

// slotWait is how long a request waits for an engine that can take it. The API promises at least 10 s.
func (c Config) slotWait() time.Duration {
	return time.Duration(c.SlotWaitMs) * time.Millisecond
}
