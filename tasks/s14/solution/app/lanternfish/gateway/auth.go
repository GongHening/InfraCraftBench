// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// KeyRecord is the control service's view of an API key.
type KeyRecord struct {
	KeyID       string          `json:"key_id"`
	TenantID    int64           `json:"tenant_id"`
	TenantName  string          `json:"tenant_name"`
	Status      string          `json:"status"`
	SharedOptIn bool            `json:"shared_opt_in"`
	PricesNano  json.RawMessage `json:"prices_nano"`
}

type cachedKey struct {
	Record  KeyRecord `json:"record"`
	Missing bool      `json:"missing"`
	Expires time.Time `json:"expires"`
}

var (
	errRevokedKey  = errors.New("revoked API key")
	errUnknownKey  = errors.New("unknown or inactive API key")
	errControlDown = errors.New("control service unavailable")
)

// KeyCache keeps a short in-memory lease. Control errors cannot renew it.
type KeyCache struct {
	mu      sync.Mutex
	entries map[string]cachedKey
	ttl     time.Duration
	negTTL  time.Duration
	control string
	token   string
	client  *http.Client
}

// A new replica acquires its own leases.
func NewKeyCache(cfg Config) *KeyCache {
	return &KeyCache{
		entries: make(map[string]cachedKey),
		ttl:     cfg.keyTTL(),
		negTTL:  500 * time.Millisecond,
		control: strings.TrimRight(cfg.ControlURL, "/"),
		token:   cfg.InternalToken,
		client:  &http.Client{Timeout: 400 * time.Millisecond},
	}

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
		if entry.Record.Status == "revoked" {
			return KeyRecord{}, errRevokedKey
		}
		if entry.Missing {
			return KeyRecord{}, errUnknownKey
		}
		return entry.Record, nil
	}
	record, found, err := c.fetch(h)
	if err != nil {
		return KeyRecord{}, errControlDown
	}
	if !found || record.Status != "active" {
		c.mu.Lock()
		c.entries[h] = cachedKey{Record: record, Missing: true, Expires: now.Add(c.negTTL)}
		c.mu.Unlock()
		if found && record.Status == "revoked" {
			return KeyRecord{}, errRevokedKey
		}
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

func bearer(r *http.Request) (string, bool) {
	value := r.Header.Get("Authorization")
	if !strings.HasPrefix(value, "Bearer ") {
		return "", false
	}
	key := strings.TrimSpace(strings.TrimPrefix(value, "Bearer "))
	return key, key != ""
}
