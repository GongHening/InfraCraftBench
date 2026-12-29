// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// KeyRecord is the control service's view of an API key.
type KeyRecord struct {
	KeyID       string `json:"key_id"`
	TenantID    int64  `json:"tenant_id"`
	TenantName  string `json:"tenant_name"`
	Status      string `json:"status"`
	SharedOptIn bool   `json:"shared_opt_in"`
}

type cachedKey struct {
	Record  KeyRecord `json:"record"`
	Missing bool      `json:"missing"`
	Expires time.Time `json:"expires"`
}

var (
	errUnknownKey  = errors.New("unknown or inactive API key")
	errControlDown = errors.New("control service unavailable")
)

// KeyCache resolves API keys to tenants. Lookups are cached so that the request path does not
// depend on the control service, and the cache is saved to the data volume so that a restarted
// replica can serve at once, also while the control service is still starting.
type KeyCache struct {
	mu       sync.Mutex
	entries  map[string]cachedKey
	ttl      time.Duration
	negTTL   time.Duration
	control  string
	token    string
	client   *http.Client
	snapshot string
}

// NewKeyCache creates the cache and loads the snapshot of a previous run, if any.
func NewKeyCache(cfg Config) *KeyCache {
	c := &KeyCache{
		entries: make(map[string]cachedKey),
		ttl:     cfg.keyTTL(),
		negTTL:  30 * time.Second,
		control: strings.TrimRight(cfg.ControlURL, "/"),
		token:   cfg.InternalToken,
		client:  &http.Client{Timeout: 2 * time.Second},
	}
	if cfg.DataDir != "" {
		c.snapshot = filepath.Join(cfg.DataDir, "gateway-keycache.json")
		c.load()
	}
	return c
}

func hashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// Lookup returns the record of an active key.
func (c *KeyCache) Lookup(key string) (KeyRecord, error) {
	h := hashKey(key)
	now := time.Now()
	c.mu.Lock()
	entry, ok := c.entries[h]
	c.mu.Unlock()
	if ok && now.Before(entry.Expires) {
		if entry.Missing {
			return KeyRecord{}, errUnknownKey
		}
		return entry.Record, nil
	}
	record, found, err := c.fetch(h)
	if err != nil {
		if ok && !entry.Missing {
			// Keep serving the last known answer while the control service is unreachable.
			entry.Expires = now.Add(c.ttl)
			c.mu.Lock()
			c.entries[h] = entry
			c.mu.Unlock()
			log.Printf("auth: %v; extending cached key %s", err, entry.Record.KeyID)
			return entry.Record, nil
		}
		return KeyRecord{}, errControlDown
	}
	if !found || record.Status != "active" {
		c.mu.Lock()
		c.entries[h] = cachedKey{Missing: true, Expires: now.Add(c.negTTL)}
		c.mu.Unlock()
		return KeyRecord{}, errUnknownKey
	}
	c.mu.Lock()
	c.entries[h] = cachedKey{Record: record, Expires: now.Add(c.ttl)}
	c.mu.Unlock()
	return record, nil
}

// Size is the number of cached keys.
func (c *KeyCache) Size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func (c *KeyCache) fetch(hash string) (KeyRecord, bool, error) {
	var record KeyRecord
	request, err := http.NewRequest(http.MethodGet, c.control+"/internal/v1/keys/"+hash, nil)
	if err != nil {
		return record, false, err
	}
	request.Header.Set("X-LF-Internal-Token", c.token)
	response, err := c.client.Do(request)
	if err != nil {
		return record, false, err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		if err := json.NewDecoder(response.Body).Decode(&record); err != nil {
			return record, false, fmt.Errorf("decode key record: %w", err)
		}
		return record, true, nil
	case http.StatusNotFound:
		return record, false, nil
	default:
		return record, false, fmt.Errorf("control answered %d", response.StatusCode)
	}
}

// Persist writes the cache so that a restarted replica starts warm.
func (c *KeyCache) Persist() error {
	if c.snapshot == "" {
		return nil
	}
	c.mu.Lock()
	data, err := json.Marshal(c.entries)
	c.mu.Unlock()
	if err != nil {
		return err
	}
	tmp := c.snapshot + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, c.snapshot)
}

func (c *KeyCache) load() {
	data, err := os.ReadFile(c.snapshot)
	if err != nil {
		return
	}
	var entries map[string]cachedKey
	if err := json.Unmarshal(data, &entries); err != nil {
		log.Printf("auth: ignoring unreadable key cache snapshot: %v", err)
		return
	}
	now := time.Now()
	loaded := 0
	for hash, entry := range entries {
		if now.Before(entry.Expires) {
			c.entries[hash] = entry
			loaded++
		}
	}
	log.Printf("auth: warm start with %d cached keys", loaded)
}

// PersistLoop saves the cache periodically.
func (c *KeyCache) PersistLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for range ticker.C {
		if err := c.Persist(); err != nil {
			log.Printf("auth: persist key cache: %v", err)
		}
	}
}

func bearer(r *http.Request) (string, bool) {
	value := r.Header.Get("Authorization")
	if !strings.HasPrefix(value, "Bearer ") {
		return "", false
	}
	key := strings.TrimSpace(strings.TrimPrefix(value, "Bearer "))
	return key, key != ""
}
