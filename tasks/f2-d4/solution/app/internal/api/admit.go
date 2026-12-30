// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import "sync/atomic"

// admit counts the chat completion requests that are in flight and enforces the in-flight limit.
// A high bit closes admission. Taking a slot and starting the drain
// are ordered by a single atomic word, with no lock across a device call.
type admit struct {
	limit int64
	n     atomic.Int64
}

func newAdmit(limit int) *admit {
	return &admit{limit: int64(limit)}
}

const draining int64 = 1 << 62

func (a *admit) close()       { a.n.Or(draining) }
func (a *admit) closed() bool { return a.n.Load()&draining != 0 }

// tryAcquire counts one more request in flight unless full or draining.
func (a *admit) tryAcquire() bool {
	for {
		cur := a.n.Load()
		if cur&draining != 0 || cur >= a.limit {
			return false
		}
		if a.n.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// release ends one request that tryAcquire counted. Every path of a handler ends in exactly one release (defer).
func (a *admit) release() {
	a.n.Add(-1)
}

func (a *admit) inFlight() int {
	return int(a.n.Load() &^ draining)
}
