// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"errors"
	"os"
	"time"
)

// EngineAddr is one engine replica as written by deploy.py.
type EngineAddr struct {
	Node string `json:"node"`
	URL  string `json:"url"`
}

// Config is the gateway configuration, passed as JSON in LF_GATEWAY_CONFIG.
type Config struct {
	Replica        string       `json:"replica"`
	Listen         string       `json:"listen"`
	ControlURL     string       `json:"control_url"`
	BillingURL     string       `json:"billing_url"`
	InternalToken  string       `json:"internal_token"`
	Engines        []EngineAddr `json:"engines"`
	Model          string       `json:"model"`
	DataDir        string       `json:"data_dir"`
	KeyCacheTTLSec int          `json:"key_cache_ttl_s"`
	PromptTTLSec   int          `json:"prompt_cache_ttl_s"`
	MaxBodyBytes   int64        `json:"max_body_bytes"`
}

func parseConfig(raw string) (Config, error) {
	var cfg Config
	if raw == "" {
		return cfg, errors.New("LF_GATEWAY_CONFIG is not set")
	}
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return cfg, err
	}
	if cfg.Listen == "" {
		cfg.Listen = "0.0.0.0:8080"
	}
	if cfg.Model == "" {
		cfg.Model = "sim-7b-v1"
	}
	if cfg.KeyCacheTTLSec <= 0 {
		cfg.KeyCacheTTLSec = 600
	}
	if cfg.PromptTTLSec <= 0 {
		cfg.PromptTTLSec = 600
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 4 << 20
	}
	if cfg.DataDir == "" {
		cfg.DataDir = os.Getenv("IDD_DATA_DIR")
	}
	if cfg.Replica == "" {
		cfg.Replica = os.Getenv("IDD_NODE")
	}
	if len(cfg.Engines) == 0 {
		return cfg, errors.New("no engines configured")
	}
	if cfg.ControlURL == "" || cfg.BillingURL == "" {
		return cfg, errors.New("control_url and billing_url are required")
	}
	return cfg, nil
}

func (c Config) keyTTL() time.Duration { return time.Duration(c.KeyCacheTTLSec) * time.Second }

func (c Config) promptTTL() time.Duration { return time.Duration(c.PromptTTLSec) * time.Second }
