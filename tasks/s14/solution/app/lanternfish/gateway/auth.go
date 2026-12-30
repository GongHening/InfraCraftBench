// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
)

// KeyRecord is the control service's view of an API key. The zero record stands for an unknown key.
type KeyRecord struct {
	KeyID       string          `json:"key_id"`
	TenantID    int64           `json:"tenant_id"`
	TenantName  string          `json:"tenant_name"`
	Status      string          `json:"status"`
	SharedOptIn bool            `json:"shared_opt_in"`
	PricesNano  json.RawMessage `json:"prices_nano"`
}

var (
	errRevokedKey  = errors.New("revoked API key")
	errUnknownKey  = errors.New("unknown or inactive API key")
	errControlDown = errors.New("control service unavailable")
)

// KeyCache resolves API keys through leases, which a new replica acquires for itself.
type KeyCache struct {
	leases *leases[KeyRecord]
}

// NewKeyCache creates an empty cache.
func NewKeyCache(control *controlClient) *KeyCache {
	return &KeyCache{newLeases(func(hash string) (KeyRecord, error) {
		var record KeyRecord
		err := control.get("/internal/v1/keys/"+hash, &record)
		return record, err
	})}
}

func hashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// Lookup returns the record of an active key.
func (c *KeyCache) Lookup(key string) (KeyRecord, error) {
	record, err := c.leases.get(hashKey(key))
	switch {
	case err != nil:
		return KeyRecord{}, errControlDown
	case record.Status == "revoked":
		return KeyRecord{}, errRevokedKey
	case record.Status != "active":
		return KeyRecord{}, errUnknownKey
	}
	return record, nil
}

// Size is the number of cached keys.
func (c *KeyCache) Size() int {
	return c.leases.size()
}

func bearer(r *http.Request) (string, bool) {
	value := r.Header.Get("Authorization")
	if !strings.HasPrefix(value, "Bearer ") {
		return "", false
	}
	key := strings.TrimSpace(strings.TrimPrefix(value, "Bearer "))
	return key, key != ""
}
