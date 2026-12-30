// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sync"
	"time"
)

// DigestIndex mirrors the block hashes that each engine has in its cache (cache-keys.md Section 5).
type DigestIndex struct {
	mu      sync.RWMutex
	engines map[string]*engineDigest
}

type engineDigest struct {
	incarnation string
	cursor      uint64
	hashes      map[Hash]struct{}
}

// NewDigestIndex returns an empty index.
func NewDigestIndex() *DigestIndex {
	return &DigestIndex{engines: map[string]*engineDigest{}}
}

// Match counts how many leading hashes the replica holds.
func (d *DigestIndex) Match(replica string, hashes []Hash) int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	engine := d.engines[replica]
	if engine == nil {
		return 0
	}
	for i, hash := range hashes {
		if _, ok := engine.hashes[hash]; !ok {
			return i
		}
	}
	return len(hashes)
}

// digestReply is one answer of the feed.
type digestReply struct {
	Incarnation string   `json:"incarnation"`
	Cursor      uint64   `json:"cursor"`
	Reset       bool     `json:"reset"`
	Stored      []string `json:"stored"`
	Removed     []string `json:"removed"`
}

func decodeHashes(texts []string) ([]Hash, error) {
	hashes := make([]Hash, len(texts))
	for i, text := range texts {
		if len(text) != hex.EncodedLen(len(hashes[i])) {
			return nil, fmt.Errorf("invalid block hash %q", text)
		}
		if _, err := hex.Decode(hashes[i][:], []byte(text)); err != nil {
			return nil, err
		}
	}
	return hashes, nil
}

// apply takes in the changes of one engine.
func (d *DigestIndex) apply(replica string, reply *digestReply) error {
	stored, err := decodeHashes(reply.Stored)
	if err != nil {
		return err
	}
	removed, err := decodeHashes(reply.Removed)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	engine := d.engines[replica]
	if engine == nil || reply.Reset {
		engine = &engineDigest{hashes: make(map[Hash]struct{}, len(stored))}
		d.engines[replica] = engine
	}
	for _, hash := range removed {
		delete(engine.hashes, hash)
	}
	for _, hash := range stored {
		engine.hashes[hash] = struct{}{}
	}
	engine.incarnation, engine.cursor = reply.Incarnation, reply.Cursor
	return nil
}

// poll asks one engine for what has changed since the last answer.
func (d *DigestIndex) poll(ctx context.Context, client *http.Client, r *Replica) error {
	query := ""
	d.mu.RLock()
	if engine := d.engines[r.Name]; engine != nil {
		query = fmt.Sprintf("?incarnation=%s&cursor=%d", url.QueryEscape(engine.incarnation), engine.cursor)
	}
	d.mu.RUnlock()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.URL+"/internal/v1/cache/digest"+query, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	var reply digestReply
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return err
	}
	return d.apply(r.Name, &reply)
}

// Run starts to follow every replica until the context ends. Each has its own loop, so one that does not answer
// delays no other.
func (d *DigestIndex) Run(ctx context.Context, pool *Pool, interval time.Duration) {
	client := &http.Client{Timeout: 2 * time.Second}
	for _, r := range pool.Replicas() {
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for failures := 0; ; {
				if err := d.poll(ctx, client, r); err == nil {
					failures = 0
				} else {
					if failures%30 == 0 {
						log.Printf("digest of %s: %v", r.Name, err)
					}
					failures++
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
}
