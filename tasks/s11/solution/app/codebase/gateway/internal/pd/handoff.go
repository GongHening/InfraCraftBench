// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package pd relays the versioned engine-to-engine handoff without decoding numeric fields.
package pd

import (
	"encoding/json"
	"fmt"
)

// ForwardHandoff returns the handoff record byte for byte. It refuses a record that was made under
// another config version than the request's.
func ForwardHandoff(raw json.RawMessage, version int64) (json.RawMessage, error) {
	var header struct {
		Version int64 `json:"config_version"`
	}
	if err := json.Unmarshal(raw, &header); err != nil {
		return nil, err
	}
	if header.Version != version {
		return nil, fmt.Errorf("handoff of config version %d, want %d", header.Version, version)
	}
	return raw, nil
}
