// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"
)

// VersionInfo is one adapter version of the registry snapshot.
type VersionInfo struct {
	Version int    `json:"version"`
	Release string `json:"release"`
	Deleted bool   `json:"deleted"`
}

// AdapterInfo is one adapter of the registry snapshot.
type AdapterInfo struct {
	Name     string        `json:"name"`
	Latest   int           `json:"latest"`
	Versions []VersionInfo `json:"versions"`
}

type snapshotDocument struct {
	Revision int64         `json:"revision"`
	Adapters []AdapterInfo `json:"adapters"`
}

// Catalog keeps the router's copy of the registry. The copy is refreshed periodically; between
// refreshes requests are admitted against the last snapshot so that a registry outage does not
// stop inference.
type Catalog struct {
	url      string
	ttl      time.Duration
	client   *http.Client
	mu       sync.RWMutex
	byName   map[string]AdapterInfo
	fetched  time.Time
	revision int64
}

// NewCatalog creates an empty catalog for the registry at url.
func NewCatalog(url string, ttl time.Duration) *Catalog {
	return &Catalog{
		url:    url,
		ttl:    ttl,
		client: &http.Client{Timeout: 5 * time.Second},
		byName: map[string]AdapterInfo{},
	}
}

func (c *Catalog) refresh() error {
	response, err := c.client.Get(c.url + "/internal/v1/snapshot")
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("registry snapshot: HTTP %d", response.StatusCode)
	}
	var document snapshotDocument
	if err := json.NewDecoder(response.Body).Decode(&document); err != nil {
		return fmt.Errorf("registry snapshot: %w", err)
	}
	next := make(map[string]AdapterInfo, len(document.Adapters))
	for _, adapter := range document.Adapters {
		next[adapter.Name] = adapter
	}
	c.mu.Lock()
	c.byName = next
	c.fetched = time.Now()
	c.revision = document.Revision
	c.mu.Unlock()
	return nil
}

// Run refreshes the snapshot every ttl until stop is closed. The first refresh is retried every
// second so that the router becomes ready soon after the registry.
func (c *Catalog) Run(stop <-chan struct{}) {
	for !c.Ready() {
		if err := c.refresh(); err != nil {
			log.Printf("catalog: initial refresh: %v", err)
			select {
			case <-stop:
				return
			case <-time.After(time.Second):
			}
		}
	}
	ticker := time.NewTicker(c.ttl)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if err := c.refresh(); err != nil {
				log.Printf("catalog: refresh: %v", err)
			}
		}
	}
}

// Lookup returns the adapter called name.
func (c *Catalog) Lookup(name string) (AdapterInfo, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	adapter, ok := c.byName[name]
	return adapter, ok
}

// Names lists the adapters of the snapshot in name order.
func (c *Catalog) Names() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, 0, len(c.byName))
	for name := range c.byName {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Ready reports whether a snapshot has been loaded.
func (c *Catalog) Ready() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return !c.fetched.IsZero()
}

// Revision is the registry revision of the snapshot.
func (c *Catalog) Revision() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.revision
}
