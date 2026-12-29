// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package config reads the gateway's settings from the environment that deploy.py sets.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Tenant is one entry of inventory config.tenants.
type Tenant struct {
	ID     string `json:"id"`
	APIKey string `json:"api_key"`
}

// Config holds every gateway setting.
type Config struct {
	Listen          string
	ControlURL      string
	InternalToken   string
	Tenants         []Tenant
	ExpectEngines   int
	DispatchTimeout time.Duration
	MaxBodyBytes    int64
	Release         string
	Alias           string
	MaxContext      int
}

func env(name, fallback string) string {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		return v
	}
	return fallback
}

// FromEnv builds the configuration; it fails when the tenant list is missing or malformed.
func FromEnv() (Config, error) {
	cfg := Config{
		Listen:          env("FENNEL_LISTEN", "0.0.0.0:8080"),
		ControlURL:      env("FENNEL_CONTROL_URL", "http://127.0.0.1:7100"),
		InternalToken:   env("FENNEL_INTERNAL_TOKEN", ""),
		DispatchTimeout: 10 * time.Minute,
		MaxBodyBytes:    4 << 20,
		Release:         "sim-7b-v1",
		Alias:           "sim-7b",
		MaxContext:      8192,
	}
	if err := json.Unmarshal([]byte(env("FENNEL_TENANTS", "[]")), &cfg.Tenants); err != nil {
		return cfg, fmt.Errorf("FENNEL_TENANTS: %w", err)
	}
	if len(cfg.Tenants) == 0 {
		return cfg, fmt.Errorf("FENNEL_TENANTS: no tenant configured")
	}
	n, err := strconv.Atoi(env("FENNEL_EXPECT_ENGINES", "4"))
	if err != nil || n < 1 {
		return cfg, fmt.Errorf("FENNEL_EXPECT_ENGINES: %q", env("FENNEL_EXPECT_ENGINES", ""))
	}
	cfg.ExpectEngines = n
	if v := env("FENNEL_DISPATCH_TIMEOUT_MS", ""); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil || ms <= 0 {
			return cfg, fmt.Errorf("FENNEL_DISPATCH_TIMEOUT_MS: %q", v)
		}
		cfg.DispatchTimeout = time.Duration(ms) * time.Millisecond
	}
	return cfg, nil
}
