// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import "sync/atomic"

// admit counts the chat completion requests that are in flight and enforces the in-flight limit.
// It is a bare compare-and-swap counter: deciding about the limit takes tens of microseconds and never waits for the engine,
// the tokenizer or the device, so a burst of 512 concurrent requests is answered at once.
type admit struct {
	limit int64
	n     atomic.Int64
}

func newAdmit(limit int) *admit {
	return &admit{limit: int64(limit)}
}

// tryAcquire counts one more request in flight and reports true, unless the limit has been reached.
func (a *admit) tryAcquire() bool {
	for {
		cur := a.n.Load()
		if cur >= a.limit {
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
	return int(a.n.Load())
}
