package dev

import (
	"encoding/json"
	"fmt"
	"math"
	"os"

	"infracraftbench/simaccel/daemon/internal/sac"
)

// ModelTable is the device model table: the builtin families of the core with the latency constants of this variant
// (--latency-params). The weights, KV size and context of a family are the core's; only the six constants of the
// T_step model are variant parameters (DESIGN.md section 6: "the constants of the builtin model table").
type ModelTable struct {
	override map[string]sac.Latency
}

// LatencyJSON is one family of the --latency-params file.
type LatencyJSON struct {
	C0 float64 `json:"c0_ns"`
	C1 float64 `json:"c1_ns_per_token"`
	C2 float64 `json:"c2_ns_per_pair"`
	C3 float64 `json:"c3_ns_per_seq"`
	C4 float64 `json:"c4_ns_per_ctx"`
	C5 float64 `json:"c5_ns_per_lora"`
}

// BuiltinTable returns the table without overrides.
func BuiltinTable() *ModelTable { return &ModelTable{} }

// LoadModelTable reads a JSON object {"sim-1b": {"c0_ns": ..., ...}, ...}; families that it does not name keep the
// builtin constants.
func LoadModelTable(path string) (*ModelTable, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m map[string]LatencyJSON
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	t := &ModelTable{override: map[string]sac.Latency{}}
	for fam, l := range m {
		if _, rc := sac.BuiltinModel(fam, "v1"); rc != sac.OK {
			return nil, fmt.Errorf("%s: %q is not a family of the device model table", path, fam)
		}
		for _, v := range []float64{l.C0, l.C1, l.C2, l.C3, l.C4, l.C5} {
			if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("%s: %q: constants must be finite and >= 0", path, fam)
			}
		}
		t.override[fam] = sac.Latency{C0: l.C0, C1: l.C1, C2: l.C2, C3: l.C3, C4: l.C4, C5: l.C5}
	}
	return t, nil
}

// Spec returns the model spec of (modelID, version): rc is sac.OK, sac.ErrInvalidArgument (name outside the grammar)
// or sac.ErrNotFound (family not in the table).
func (t *ModelTable) Spec(modelID, version string) (sac.ModelSpec, int32) {
	s, rc := sac.BuiltinModel(modelID, version)
	if rc != sac.OK {
		return s, rc
	}
	if t != nil {
		if l, ok := t.override[modelID]; ok {
			s.Latency = l
		}
	}
	return s, sac.OK
}

// Families lists the families of the table.
func (t *ModelTable) Families() []string { return []string{"sim-1b", "sim-3b", "sim-7b"} }

// The adapters of the device (docs/simaccel.md Section 2.1, [initial]): an adapter, whatever its base model, has 128 MiB of
// weights. It takes an adapter slot and no HBM; the size is that of its files (1:8 scaled) and sets the time to load it.
const (
	// AdapterWeightsBytes is the real size of the weights of an adapter.
	AdapterWeightsBytes = 128 << 20
	// AdapterLoadTimeNs is the modelled duration of LoadLoRA, before the time scale: 64 ms.
	AdapterLoadTimeNs = 64_000_000
)

// AvailableLora is an adapter release that the device may load (GetDeviceInfo.available_loras): the adapter and the release of
// its base model.
type AvailableLora struct {
	LoraID, Version, ModelID, ModelVersion string
}
