// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// DigestIndex mirrors which block hashes each engine reports as cached (feed hyd/1).
type DigestIndex struct {
	mu      sync.RWMutex
	sets    map[string]map[uint64]struct{}
	cursors map[string]uint64
}

// NewDigestIndex returns an empty index.
func NewDigestIndex() *DigestIndex {
	return &DigestIndex{sets: map[string]map[uint64]struct{}{}, cursors: map[string]uint64{}}
}

// Match counts how many leading hashes the replica holds.
func (d *DigestIndex) Match(replica string, hashes []uint64) int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	set := d.sets[replica]
	n := 0
	for _, h := range hashes {
		if _, ok := set[h]; !ok {
			break
		}
		n++
	}
	return n
}

// Size returns the number of hashes known for a replica.
func (d *DigestIndex) Size(replica string) int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.sets[replica])
}

type digestReply struct {
	Cursor uint64   `json:"cursor"`
	Stored []string `json:"stored"`
}

func (d *DigestIndex) pollOne(ctx context.Context, client *http.Client, r *Replica) error {
	d.mu.RLock()
	cursor := d.cursors[r.Name]
	d.mu.RUnlock()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("%s/internal/v1/cache/digest?cursor=%d", r.URL, cursor), nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("digest %s: status %d", r.Name, resp.StatusCode)
	}
	var reply digestReply
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	set := d.sets[r.Name]
	if set == nil {
		set = map[uint64]struct{}{}
		d.sets[r.Name] = set
	}
	for _, text := range reply.Stored {
		h, err := strconv.ParseUint(text, 16, 64)
		if err != nil {
			continue
		}
		set[h] = struct{}{}
	}
	// The feed is append-only; never move the cursor backwards.
	if reply.Cursor > d.cursors[r.Name] {
		d.cursors[r.Name] = reply.Cursor
	}
	return nil
}

// Run polls every replica until the context ends.
func (d *DigestIndex) Run(ctx context.Context, pool *Pool, interval time.Duration) {
	client := &http.Client{Timeout: 2 * time.Second}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	failures := map[string]int{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, r := range pool.Replicas() {
			if err := d.pollOne(ctx, client, r); err != nil {
				failures[r.Name]++
				if failures[r.Name]%30 == 1 {
					log.Printf("digest poll %s: %v", r.Name, err)
				}
				continue
			}
			failures[r.Name] = 0
		}
	}
}
