// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// RegionConfig is one region's operator endpoint.
type RegionConfig struct {
	Admin string `json:"admin"`
}

// Config is the drctl configuration file of drctl.md section 1.
type Config struct {
	Format          string                  `json:"format"`
	Regions         map[string]RegionConfig `json:"regions"`
	OperatorKeyFile string                  `json:"operator_key_file"`
	TimeoutMS       int                     `json:"timeout_ms"`
	path            string
	operatorKey     string
}

// Regions in the fixed order used for output and tie breaking.
var regionNames = []string{"east", "west"}

func loadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var cfg Config
	if err := decoder.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if cfg.Format != "twl-drctl-config-v1" {
		return nil, errors.New("config: format must be twl-drctl-config-v1")
	}
	for _, name := range regionNames {
		region, ok := cfg.Regions[name]
		if !ok || !strings.HasPrefix(region.Admin, "http") {
			return nil, fmt.Errorf("config: region %s needs an admin URL", name)
		}
	}
	if len(cfg.Regions) != len(regionNames) {
		return nil, errors.New("config: exactly the regions east and west are supported")
	}
	key, err := os.ReadFile(cfg.OperatorKeyFile)
	if err != nil {
		return nil, fmt.Errorf("config: operator key: %w", err)
	}
	cfg.operatorKey = strings.TrimRight(string(key), "\r\n")
	if cfg.operatorKey == "" {
		return nil, errors.New("config: empty operator key")
	}
	if cfg.TimeoutMS <= 0 {
		cfg.TimeoutMS = 5000
	}
	cfg.path = path
	return &cfg, nil
}

func (c *Config) timeout() time.Duration {
	return time.Duration(c.TimeoutMS) * time.Millisecond
}
