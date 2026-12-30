package main

// Pruning of indeterminate puts.
//
// load() keeps an indeterminate operation (:info, or invoked and never completed) open until after the
// last event, because it may have taken effect at any time after its invocation. Every such operation is
// then concurrent with all later operations on its key, and the search over a key with many of them grows
// with the number of ways they can interleave. For some keys the recorded results already show that
// none of the indeterminate puts can have changed anything that was observed. Those puts are dropped
// before the check, which leaves the verdict unchanged.
//
// A key qualifies when
//
//  1. all its operations are gets and unconditional puts (no delete, no conditional put, definite or
//     indeterminate), every completed put returned OK and every completed get returned OK or NOT_FOUND;
//  2. the versions returned by its completed puts are exactly 1..N, each once (N = number of completed
//     puts); and
//  3. no completed get returned a version above N.
//
// Why the verdict is the same with and without the indeterminate puts of such a key. Without deletes the
// key never becomes non-live again, so the reclaim rule (a version that restarts at 1) never applies, and
// the k-th put that takes effect always yields version k. In any linearization of the whole history the
// completed puts therefore sit at exactly the positions given by the versions they returned, and by (2)
// those positions are 1..N. A put that is indeterminate and did take effect sits at a position above N. By
// (3) every get that returned a version returned one v <= N, and is linearized while exactly v puts have
// taken effect, so before any indeterminate put that took effect; so are the gets that returned NOT_FOUND
// (no put has taken effect). All completed operations are thus ordered before every indeterminate put that
// took effect, and deleting those puts from the linearization leaves a linearization of the rest. An
// indeterminate put that took no effect can be deleted without changing anything. In the other direction
// a linearization of the history without the puts is one of the whole history in which none of them took
// effect: put each of them after everything else, where it changes nothing. That place is always legal,
// because an indeterminate operation stays open until after the last event (so no operation has to come
// after it) and everything that has to come before it does. A key that fails any condition keeps its
// indeterminate operations: a gap in the versions or a get above N is exactly what an indeterminate put
// that did take effect looks like.

import "github.com/anishathalye/porcupine"

// pruneStats says what pruneUnknownPuts did.
type pruneStats struct {
	unknown int // indeterminate operations before pruning (puts, gets and anything else)
	dropped int // indeterminate puts removed
	keys    int // keys that lost at least one operation
}

// keyFacts is what the operations of one key show about its indeterminate puts.
type keyFacts struct {
	dels     bool     // a delete, completed or not
	conds    bool     // a conditional put, completed or not
	bad      bool     // an operation that is neither get nor put, a completed put that did not return OK, or a completed get that returned neither OK nor NOT_FOUND
	versions []uint64 // versions returned by completed unconditional puts
	maxGet   uint64   // highest version returned by a completed get
	unknown  int      // indeterminate unconditional puts
}

// collectFacts reads the operations once and returns the facts of every key and the number of
// indeterminate operations.
func collectFacts(ops []porcupine.Operation) (map[string]*keyFacts, int) {
	facts := map[string]*keyFacts{}
	unknown := 0
	for _, op := range ops {
		in, out := op.Input.(input), op.Output.(output)
		f := facts[in.Key]
		if f == nil {
			f = &keyFacts{}
			facts[in.Key] = f
		}
		done := out.Status != "UNKNOWN"
		if !done {
			unknown++
		}
		switch {
		case in.Op == "get":
			switch {
			case !done:
			case out.Status == "OK":
				f.maxGet = max(f.maxGet, out.Ver)
			case out.Status != "NOT_FOUND":
				f.bad = true
			}
		case in.Op == "put" && in.Cond:
			f.conds = true
		case in.Op == "put":
			switch {
			case !done:
				f.unknown++
			case out.Status == "OK":
				f.versions = append(f.versions, out.Ver)
			default:
				f.bad = true
			}
		case in.Op == "del":
			f.dels = true
		default:
			f.bad = true
		}
	}
	return facts, unknown
}

// droppable says whether the indeterminate puts of the key can be dropped (conditions 1 to 3 above).
func (f *keyFacts) droppable() bool {
	if f.dels || f.conds || f.bad || f.unknown == 0 {
		return false
	}
	n := uint64(len(f.versions))
	if f.maxGet > n {
		return false
	}
	seen := make([]bool, n+1)
	for _, v := range f.versions {
		if v < 1 || v > n || seen[v] {
			return false
		}
		seen[v] = true
	}
	return true
}

// removeUnknownPuts returns ops without the indeterminate unconditional puts of the keys in drop.
func removeUnknownPuts(ops []porcupine.Operation, drop map[string]bool) []porcupine.Operation {
	kept := make([]porcupine.Operation, 0, len(ops))
	for _, op := range ops {
		in := op.Input.(input)
		if drop[in.Key] && in.Op == "put" && !in.Cond && op.Output.(output).Status == "UNKNOWN" {
			continue
		}
		kept = append(kept, op)
	}
	return kept
}

// pruneUnknownPuts removes the indeterminate puts of every key for which that cannot change the verdict
// (see the rules above). ops is not modified; the result keeps the order of the operations that stay.
func pruneUnknownPuts(ops []porcupine.Operation) ([]porcupine.Operation, pruneStats) {
	facts, unknown := collectFacts(ops)
	st := pruneStats{unknown: unknown}
	drop := map[string]bool{}
	for k, f := range facts {
		if f.droppable() {
			drop[k] = true
			st.dropped += f.unknown
			st.keys++
		}
	}
	if len(drop) == 0 {
		return ops, st
	}
	return removeUnknownPuts(ops, drop), st
}
