// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"strings"
)

// RegionView is one region in the status output of drctl.md section 3.
type RegionView struct {
	Reachable     bool        `json:"reachable"`
	Role          string      `json:"role,omitempty"`
	Epoch         string      `json:"epoch,omitempty"`
	LagMS         json.Number `json:"lag_ms,omitempty"`
	ConflictsOpen json.Number `json:"conflicts_open,omitempty"`
	primary       string
}

// StatusView is the output of drctl status.
type StatusView struct {
	Primary string                 `json:"primary"`
	Epoch   string                 `json:"epoch"`
	Regions map[string]*RegionView `json:"regions"`
}

func readRegion(api *API, cfg *Config, name string) *RegionView {
	response, err := api.Get(strings.TrimRight(cfg.Regions[name].Admin, "/") + "/geo/v1/status")
	if err != nil || response.Status != 200 || response.JSON == nil {
		return &RegionView{Reachable: false}
	}
	view := &RegionView{Reachable: true}
	view.Role, _ = response.JSON["role"].(string)
	view.Epoch, _ = response.JSON["epoch"].(string)
	view.primary, _ = response.JSON["primary"].(string)
	if open, ok := response.JSON["conflicts_open"].(json.Number); ok {
		view.ConflictsOpen = open
	}
	if replication, ok := response.JSON["replication"].(map[string]any); ok {
		if inbound, ok := replication["inbound"].(map[string]any); ok {
			if lag, ok := inbound["lag_ms"].(json.Number); ok {
				view.LagMS = lag
			}
		}
	}
	return view
}

// epochGreater compares two decimal epochs exactly.
func epochGreater(a, b string) bool {
	x, okA := new(big.Int).SetString(a, 10)
	y, okB := new(big.Int).SetString(b, 10)
	if !okA {
		return false
	}
	if !okB {
		return true
	}
	return x.Cmp(y) > 0
}

func collectStatus(cfg *Config) *StatusView {
	api := newAPI(cfg)
	view := &StatusView{Regions: map[string]*RegionView{}}
	best := ""
	for _, name := range regionNames {
		region := readRegion(api, cfg, name)
		view.Regions[name] = region
		if region.Reachable && (best == "" || epochGreater(region.Epoch, view.Regions[best].Epoch)) {
			best = name
		}
	}
	if best != "" {
		view.Primary = view.Regions[best].primary
		view.Epoch = view.Regions[best].Epoch
	}
	return view
}

func runStatus(cfg *Config, args []string) int {
	asJSON := false
	for _, arg := range args {
		switch arg {
		case "--json":
			asJSON = true
		default:
			fmt.Fprintln(os.Stderr, "status: unknown argument", arg)
			return exitUsage
		}
	}
	view := collectStatus(cfg)
	reachable := 0
	for _, region := range view.Regions {
		if region.Reachable {
			reachable++
		}
	}
	if asJSON {
		data, _ := json.Marshal(view)
		fmt.Println(string(data))
	} else {
		for _, name := range regionNames {
			region := view.Regions[name]
			fmt.Fprintf(os.Stderr, "%-5s reachable=%v role=%s epoch=%s lag_ms=%s\n", name, region.Reachable,
				region.Role, region.Epoch, region.LagMS.String())
		}
	}
	switch reachable {
	case len(regionNames):
		return exitOK
	case 0:
		return exitUnreachable
	default:
		return exitPartial
	}
}
