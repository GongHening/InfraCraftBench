// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Package controller tracks model rollouts and tells node daemons what to fetch.
package controller

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var (
	ErrNotFound      = errors.New("not found")
	ErrNotSealed     = errors.New("version is not sealed")
	ErrRolloutActive = errors.New("another rollout of this model is running")
	ErrOrigin        = errors.New("origin unavailable")
	ErrInvalid       = errors.New("invalid argument")
)

// NodeRef is one inventory node as rendered into the controller configuration.
type NodeRef struct {
	ID  string `json:"id"`
	URL string `json:"url"`
}

// Config is rendered from the inventory by scripts/render_config.py.
type Config struct {
	Listen           string    `json:"listen"`
	StateDir         string    `json:"state_dir"`
	OriginURL        string    `json:"origin_url"`
	AdminTokenFile   string    `json:"admin_token_file"`
	Nodes            []NodeRef `json:"nodes"`
	AnnounceInterval int       `json:"announce_interval_s"`
}

// NodeStatus is the per-node part of a rollout.
type NodeStatus struct {
	ID        string `json:"id"`
	State     string `json:"state"`
	Bytes     int64  `json:"bytes"`
	UpdatedMs int64  `json:"updated_ms"`
}

// Rollout states: running, completed, failed.
type Rollout struct {
	ID        string       `json:"id"`
	Model     string       `json:"model"`
	Version   string       `json:"version"`
	State     string       `json:"state"`
	CreatedMs int64        `json:"created_ms"`
	Nodes     []NodeStatus `json:"nodes"`
}

// Report is what a daemon posts after a state change of a download.
type Report struct {
	Node    string `json:"node"`
	Rollout string `json:"rollout"`
	Model   string `json:"model"`
	Version string `json:"version"`
	State   string `json:"state"`
	Bytes   int64  `json:"bytes"`
}

type nodeInfo struct {
	LastReportMs int64
	Versions     map[string]bool
}

type Controller struct {
	mu       sync.Mutex
	cfg      Config
	rollouts []*Rollout
	nextID   int
	nodes    map[string]*nodeInfo
	client   *http.Client
}

func New(cfg Config) (*Controller, error) {
	if cfg.AnnounceInterval <= 0 {
		cfg.AnnounceInterval = 5
	}
	c := &Controller{cfg: cfg, nodes: map[string]*nodeInfo{}, client: &http.Client{Timeout: 10 * time.Second}}
	for _, n := range cfg.Nodes {
		c.nodes[n.ID] = &nodeInfo{Versions: map[string]bool{}}
	}
	if err := os.MkdirAll(cfg.StateDir, 0o755); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(c.statePath())
	if err == nil {
		var saved struct {
			NextID   int        `json:"next_id"`
			Rollouts []*Rollout `json:"rollouts"`
		}
		if err := json.Unmarshal(data, &saved); err != nil {
			return nil, fmt.Errorf("controller state: %v", err)
		}
		c.nextID, c.rollouts = saved.NextID, saved.Rollouts
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return c, nil
}

func (c *Controller) statePath() string { return filepath.Join(c.cfg.StateDir, "rollouts.json") }

// persist must be called with c.mu held.
func (c *Controller) persist() {
	data, err := json.Marshal(map[string]interface{}{"next_id": c.nextID, "rollouts": c.rollouts})
	if err != nil {
		log.Printf("controller: encode state: %v", err)
		return
	}
	if err := os.WriteFile(c.statePath(), data, 0o644); err != nil {
		log.Printf("controller: write state: %v", err)
	}
}

type originVersions struct {
	Versions []struct {
		Version string `json:"version"`
		Sealed  bool   `json:"sealed"`
	} `json:"versions"`
}

func (c *Controller) checkOrigin(model, version string) error {
	resp, err := c.client.Get(c.cfg.OriginURL + "/v1/models/" + model + "/versions")
	if err != nil {
		return ErrOrigin
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return ErrOrigin
	}
	var listing originVersions
	if err := json.NewDecoder(resp.Body).Decode(&listing); err != nil {
		return ErrOrigin
	}
	for _, v := range listing.Versions {
		if v.Version == version {
			if !v.Sealed {
				return ErrNotSealed
			}
			return nil
		}
	}
	return ErrNotFound
}

// Create starts a rollout of model/version to every inventory node.
func (c *Controller) Create(model, version string) (Rollout, error) {
	if model == "" || version == "" {
		return Rollout{}, ErrInvalid
	}
	if err := c.checkOrigin(model, version); err != nil {
		return Rollout{}, err
	}
	c.mu.Lock()
	for _, r := range c.rollouts {
		if r.Model == model && r.State == "running" {
			c.mu.Unlock()
			return Rollout{}, ErrRolloutActive
		}
	}
	c.nextID++
	r := &Rollout{ID: fmt.Sprintf("r-%d", c.nextID), Model: model, Version: version, State: "running",
		CreatedMs: time.Now().UnixMilli()}
	for _, n := range c.cfg.Nodes {
		r.Nodes = append(r.Nodes, NodeStatus{ID: n.ID, State: "announced"})
	}
	c.rollouts = append(c.rollouts, r)
	c.persist()
	snapshot := *r
	snapshot.Nodes = append([]NodeStatus(nil), r.Nodes...)
	c.mu.Unlock()
	go c.announceAll(snapshot, nil)
	return snapshot, nil
}

// announceAll tells every listed node (or all nodes when only is nil) to fetch.
func (c *Controller) announceAll(r Rollout, only map[string]bool) {
	body, _ := json.Marshal(map[string]string{"rollout": r.ID, "model": r.Model, "version": r.Version})
	var wg sync.WaitGroup
	for _, n := range c.cfg.Nodes {
		if only != nil && !only[n.ID] {
			continue
		}
		wg.Add(1)
		go func(n NodeRef) {
			defer wg.Done()
			resp, err := c.client.Post(n.URL+"/v1/announce", "application/json", bytes.NewReader(body))
			if err != nil {
				log.Printf("controller: announce %s to %s: %v", r.ID, n.ID, err)
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}(n)
	}
	wg.Wait()
}

// Run re-announces running rollouts to nodes that have not reported ready.
func (c *Controller) Run(stop <-chan struct{}) {
	ticker := time.NewTicker(time.Duration(c.cfg.AnnounceInterval) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		c.mu.Lock()
		var pending []Rollout
		var targets []map[string]bool
		for _, r := range c.rollouts {
			if r.State != "running" {
				continue
			}
			only := map[string]bool{}
			for _, n := range r.Nodes {
				if n.State != "ready" {
					only[n.ID] = true
				}
			}
			pending = append(pending, *r)
			targets = append(targets, only)
		}
		c.mu.Unlock()
		for i := range pending {
			c.announceAll(pending[i], targets[i])
		}
	}
}

// Apply records a daemon report.
func (c *Controller) Apply(rep Report) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	info, ok := c.nodes[rep.Node]
	if !ok {
		return ErrNotFound
	}
	now := time.Now().UnixMilli()
	info.LastReportMs = now
	key := rep.Model + "/" + rep.Version
	if rep.State == "ready" {
		info.Versions[key] = true
	}
	// Reports are matched by model/version: daemons started before rollout ids
	// existed only send the version they fetched.
	for _, r := range c.rollouts {
		if r.Model != rep.Model || r.Version != rep.Version || r.State != "running" {
			continue
		}
		done := true
		for i := range r.Nodes {
			if r.Nodes[i].ID == rep.Node {
				r.Nodes[i].State = rep.State
				r.Nodes[i].Bytes = rep.Bytes
				r.Nodes[i].UpdatedMs = now
			}
			if r.Nodes[i].State != "ready" {
				done = false
			}
		}
		if done {
			r.State = "completed"
			log.Printf("controller: rollout %s completed", r.ID)
		}
	}
	c.persist()
	return nil
}

func (c *Controller) Get(id string) (Rollout, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.rollouts {
		if r.ID == id {
			snapshot := *r
			snapshot.Nodes = append([]NodeStatus(nil), r.Nodes...)
			return snapshot, nil
		}
	}
	return Rollout{}, ErrNotFound
}

func (c *Controller) List() []Rollout {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Rollout, 0, len(c.rollouts))
	for _, r := range c.rollouts {
		snapshot := *r
		snapshot.Nodes = append([]NodeStatus(nil), r.Nodes...)
		out = append(out, snapshot)
	}
	return out
}

// NodeView is one entry of GET /v1/nodes.
type NodeView struct {
	ID           string   `json:"id"`
	State        string   `json:"state"`
	LastReportMs int64    `json:"last_report_ms"`
	Versions     []string `json:"versions"`
}

func (c *Controller) Nodes() []NodeView {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now().UnixMilli()
	out := []NodeView{}
	for _, n := range c.cfg.Nodes {
		info := c.nodes[n.ID]
		view := NodeView{ID: n.ID, State: "unknown", LastReportMs: info.LastReportMs, Versions: []string{}}
		if info.LastReportMs > 0 && now-info.LastReportMs < 60000 {
			view.State = "up"
		}
		for v := range info.Versions {
			view.Versions = append(view.Versions, v)
		}
		out = append(out, view)
	}
	return out
}
