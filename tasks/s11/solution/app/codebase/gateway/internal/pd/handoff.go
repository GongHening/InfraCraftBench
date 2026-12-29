// Package pd relays the versioned engine-to-engine handoff without decoding numeric fields.
package pd

import (
	"encoding/json"
	"fmt"
)

func ForwardHandoff(raw json.RawMessage, version int64) (json.RawMessage, error) {
	var header struct {
		Version int64 `json:"config_version"`
	}
	if err := json.Unmarshal(raw, &header); err != nil {
		return nil, err
	}
	if header.Version != version {
		return nil, fmt.Errorf("handoff configuration changed")
	}
	return raw, nil
}
