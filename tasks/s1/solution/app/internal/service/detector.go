// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"slices"

	"infracraftbench.local/harborstone/internal/device"
)

// operations are the kinds of device calls, in the order of the samples.
var operations = [3]string{"read", "write", "fsync"}

const (
	slowSeconds  = 0.02 // no disk is slow below this, whatever the others do
	slowFactor   = 10   // times slower than the other disks
	slowWindows  = 3    // in a row before a node is isolated
	quietWindows = 13   // in a row before it comes back, more than two pauses of a disk that is slow on and off
	lostReadings = 2    // in a row before a node counts as unreachable
)

// latency holds the 99th percentile of each kind of call in one window, 0 if there was none.
type latency [3]float64

func (l latency) complete() bool { return l[0] > 0 && l[1] > 0 && l[2] > 0 }

// between returns the latency of the calls between two samples of one device. The counters start
// again with the process. The window of a restart has no result.
func between(old, now [3]device.Sample) latency {
	var out latency
	for kind := range out {
		out[kind] = p99(old[kind], now[kind])
	}
	return out
}

func p99(old, now device.Sample) float64 {
	if now.Count <= old.Count {
		return 0
	}
	wanted := (99*(now.Count-old.Count) + 99) / 100
	var seen uint64
	for i := range now.Detail {
		if now.Detail[i] < old.Detail[i] {
			return 0
		}
		if seen += now.Detail[i] - old.Detail[i]; seen >= wanted {
			return float64(uint64(1000)<<i) / 1e9 // the upper bound of bucket i
		}
	}
	return 0
}

// outliers returns the nodes whose disk is slow in comparison with the others, and how slow. Each
// kind of call is compared on its own: a disk can be fast at everything but flushes. When all
// disks are slow there is no outlier.
func outliers(window map[string]latency) map[string]float64 {
	slow := map[string]float64{}
	for kind := range operations {
		for id, own := range window {
			var others []float64
			for other, l := range window {
				if other != id && l[kind] > 0 {
					others = append(others, l[kind])
				}
			}
			if len(others) < 2 {
				continue
			}
			slices.Sort(others)
			if own[kind] >= slowSeconds && own[kind] > slowFactor*others[len(others)/2] {
				slow[id] = max(slow[id], own[kind])
			}
		}
	}
	return slow
}

// diagnosis is the memory of the detector. It is part of the state that the controllers share, so
// that another one can go on with an incident.
type diagnosis struct {
	Missed   map[string]int `json:"missed"` // readings in a row without an answer
	Slow     map[string]int `json:"slow"`   // windows in a row as an outlier
	Isolated string         `json:"isolated"`
	Quiet    int            `json:"quiet"` // windows in a row in which the isolated node was no outlier
}

// change is a node that was isolated or came back in this window.
type change struct {
	Node    string
	State   string // firing or resolved, as in the alert
	Seconds float64
}

// advance brings the diagnosis up to date with one reading of all data nodes. At most one node is
// isolated at a time: a second one would leave shards without two healthy replicas.
func (d *diagnosis) advance(nodes []Node, answered func(id string) bool, window map[string]latency) *change {
	slow := outliers(window)
	worst := ""
	for _, n := range nodes {
		if answered(n.ID) {
			d.Missed[n.ID] = 0
		} else {
			d.Missed[n.ID] = min(d.Missed[n.ID]+1, lostReadings)
		}
		switch {
		case slow[n.ID] > 0:
			d.Slow[n.ID]++
		case window[n.ID].complete():
			d.Slow[n.ID] = 0
		}
		if d.Slow[n.ID] >= slowWindows && slow[n.ID] > slow[worst] {
			worst = n.ID
		}
	}
	if d.Isolated == "" {
		if worst == "" {
			return nil
		}
		d.Isolated, d.Quiet = worst, 0
		return &change{worst, "firing", slow[worst]}
	}
	own := window[d.Isolated]
	switch {
	case slow[d.Isolated] > 0:
		d.Quiet = 0
	case own.complete():
		d.Quiet++
	}
	if d.Quiet < quietWindows {
		return nil
	}
	back := &change{d.Isolated, "resolved", slices.Max(own[:])}
	d.Isolated, d.Quiet = "", 0
	return back
}

// apply puts the diagnosis into a view and moves the leaders accordingly.
func (d *diagnosis) apply(v *View) {
	for i := range v.Nodes {
		n := &v.Nodes[i]
		n.Reachable = d.Missed[n.ID] < lostReadings
		n.Health = "ok"
		if n.ID == d.Isolated {
			n.Health = "isolated"
		}
	}
	v.assign()
}
