// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package route keeps the gateway's view of the engines and picks one per request.
package route

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
)

// Replica is one engine as the control plane's registry reports it.
type Replica struct {
	Node          string `json:"node"`
	Address       string `json:"address"`
	Ready         bool   `json:"ready"`
	Role          string `json:"role"`
	Running       int    `json:"running"`
	Waiting       int    `json:"waiting"`
	FreeBlocks    int    `json:"free_blocks"`
	BlockTokens   int    `json:"block_tokens"`
	ConfigVersion int64  `json:"config_version"`
}

// ServingView is the serving config as the gateway uses it. The pool sizes were added for the
// disaggregation pilot; the gateway does not act on them yet.
type ServingView struct {
	Version        int64             `json:"version"`
	Mode           string            `json:"mode"`
	PrefillDevices int               `json:"prefill_devices"`
	DecodeDevices  int               `json:"decode_devices"`
	Roles          map[string]string `json:"roles"`
}

// Registry polls the control plane.
type Registry struct {
	control string
	token   string
	client  *http.Client

	mu       sync.RWMutex
	replicas []Replica
	view     ServingView
	lastOK   time.Time
}

// NewRegistry returns an empty registry; Run fills it.
func NewRegistry(control, token string) *Registry {
	return &Registry{control: control, token: token, client: &http.Client{Timeout: 2 * time.Second}}
}

func (r *Registry) get(ctx context.Context, path string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.control+path, nil)
	if err != nil {
		return err
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: status %d", path, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(into)
}

// Run polls every interval until ctx ends.
func (r *Registry) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		r.refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *Registry) refresh(ctx context.Context) {
	var listing struct {
		Replicas []Replica `json:"replicas"`
	}
	if err := r.get(ctx, "/internal/v1/replicas", &listing); err != nil {
		log.Printf("registry: %v", err)
		return
	}
	var view ServingView
	if err := r.get(ctx, "/internal/v1/serving-config", &view); err != nil {
		log.Printf("registry: %v", err)
		return
	}
	r.mu.Lock()
	r.replicas = listing.Replicas
	r.view = view
	r.lastOK = time.Now()
	r.mu.Unlock()
}

// Snapshot returns copies of the replicas and the serving view.
func (r *Registry) Snapshot() ([]Replica, ServingView) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Replica, len(r.replicas))
	copy(out, r.replicas)
	return out, r.view
}

// Fresh reports whether the last successful poll is recent.
func (r *Registry) Fresh(maxAge time.Duration) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return !r.lastOK.IsZero() && time.Since(r.lastOK) <= maxAge
}

// ReadyCount is the number of ready replicas.
func (r *Registry) ReadyCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for _, rep := range r.replicas {
		if rep.Ready {
			n++
		}
	}
	return n
}
