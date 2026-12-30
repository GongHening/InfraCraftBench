// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import "time"

// A replica counts as slow when its tokens take slowFactor times as long as those of the fastest other replica of the
// release and longer than slowCadence. Below that no difference is worth the loss of a cached prefix.
const (
	slowFactor  = 2.5
	slowCadence = 12 * time.Millisecond
	slowPause   = 5 * time.Second
)

// Avoid makes Choose prefer other replicas for a while. Afterwards new requests show whether the reason persists.
func (r *Replica) Avoid(pause time.Duration) {
	r.avoidedUntil.Store(time.Now().Add(pause).UnixNano())
}

// ObserveCadence takes in the time between two tokens of a stream and avoids the replica if it is slow.
func (p *Pool) ObserveCadence(r *Replica, interval time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	placement := p.routing.Replicas[r.Name]
	if placement.State != Active || interval <= 0 {
		return
	}
	if r.cadence == 0 {
		r.cadence = interval
	} else {
		r.cadence += (interval - r.cadence) / 8
	}
	fastest := time.Duration(0)
	now := time.Now().UnixNano()
	for _, peer := range p.replicas {
		if peer != r && p.routing.Replicas[peer.Name] == placement && peer.avoidedUntil.Load() <= now &&
			peer.cadence > 0 && (fastest == 0 || peer.cadence < fastest) {
			fastest = peer.cadence
		}
	}
	if fastest > 0 && r.cadence > slowCadence && float64(r.cadence) > slowFactor*float64(fastest) {
		r.Avoid(slowPause)
	}
}
