// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"errors"
	"os"
)

// EngineAddr is one engine replica as written by deploy.py.
type EngineAddr struct {
	Node string `json:"node"`
	URL  string `json:"url"`
}

// Config is the gateway configuration, passed as JSON in LF_GATEWAY_CONFIG.
type Config struct {
	Replica       string       `json:"replica"`
	Listen        string       `json:"listen"`
	ControlURL    string       `json:"control_url"`
	BillingURL    string       `json:"billing_url"`
	InternalToken string       `json:"internal_token"`
	Engines       []EngineAddr `json:"engines"`
	Model         string       `json:"model"`
	DataDir       string       `json:"data_dir"`
	MaxBodyBytes  int64        `json:"max_body_bytes"`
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
	if cfg.DataDir == "" {
		return cfg, errors.New("data_dir or IDD_DATA_DIR is required")
	}
	return cfg, nil
}
