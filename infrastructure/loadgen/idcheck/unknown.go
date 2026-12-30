package main

// Indeterminate puts and deletes in the search.
//
// An indeterminate put or delete may have taken effect at any time after its invocation, or never. The model
// lets the search choose, at every position where it tries the operation, between a step that changes nothing
// and the step that takes effect. That is costly in two ways, and this file removes both without changing any
// verdict. Every restriction below only takes steps away from the model (step() with the flags set returns a
// subset of the steps it returns without them), so a history that the model rejects is rejected still; the
// arguments below are for the other direction: a linearization of the history as recorded can always be turned
// into one that obeys the restrictions. They rely on one thing about indeterminate operations that load()
// guarantees: each stays open until after the last event, so no operation has to come after it, while every
// operation that returned before it was invoked has to come before it (prepare checks this).
//
// First, the step that changes nothing can be left out. An operation that took no effect is as good as one that
// took effect after the last completed operation: nothing that was recorded can tell the difference, and an
// operation that is open at the end of the history has no operation after it. So an indeterminate put or delete
// may be required to take effect whenever it is linearized (input.Applied), and the search still finds every
// linearization, with the operations that did nothing taking effect at the very end. What this stops is the
// search committing to "this one did nothing", early, while the operation is still free to take effect later,
// and finding out only when a completed operation far down the history needs the effect that the operation had.
// Each indeterminate operation that is open at the same time multiplied the number of positions that had to be
// tried before the wrong one was given up. (In a state in which its condition does not hold, a conditional
// operation can only change nothing, and so can a delete of a key that is not live; that step stays.)
//
// Leaving the step out costs something too: an operation that took no effect is then tried as taking effect at
// every position, and given up one step later. So it is done only for the keys on which the completed operations
// show that an indeterminate one must have taken effect: some version up to the highest one that a completed
// operation returned went to no completed put or delete. (A key whose versions restart after a delete can show a
// gap that is not one. That costs search time, never a verdict.) On the other keys the operations keep the step
// that changes nothing.
//
// Second, when many indeterminate puts are open at once, every subset of them and every order is a position
// to remember. Three things in the recorded results take most of that away:
//
//   - A key without deletes never becomes non-live again, so the reclaim rule never applies and every put that
//     takes effect, conditional or not, yields the next version. A put that completed with OK therefore holds
//     the version it returned, and no indeterminate put can have taken effect as that version (input.Taken).
//     Without this, the search applies an indeterminate put at every position and finds out one step later
//     that the version belongs to someone else.
//
//   - A put whose value is unique among the puts of the key and that a completed get returned, always with the
//     same version v, is the put that produced that version, so it can only have taken effect as version v
//     (input.Pin). It must have, because the get saw it.
//
//   - A put whose value no completed get of the key returned cannot be told apart from another such put by
//     anything that was recorded: while one of them is the latest put to have taken effect, no get can be
//     linearized (it would have to return that value), and nothing else looks at values. What can differ is
//     where in a linearization each of them may take effect. A put may take effect at a place if every
//     operation that returned before the put was invoked comes before the place. So a later place accepts
//     every put that an earlier place accepts, and the puts that a place accepts are the ones invoked up to
//     some time: a prefix of the order of invocation. Suppose a linearization has t of these puts take effect,
//     at the places p_1 < ... < p_t. The puts at p_1 to p_j are all accepted by p_j, so p_j accepts at least j
//     puts, and with them the j that were invoked earliest. Let the j-th earliest invoked put take effect at
//     p_j, for every j: that is a linearization again, with the same versions, and its states differ only in
//     values that nobody returned. The other puts of this kind take no effect or, if they are told to take
//     effect (Applied), take effect after everything else, in the order of their invocation. So the search may
//     require these puts to take effect in the order of their invocation (input.Rank, state.Next).
//
// The three restrictions hold whether or not the operation keeps its step that changes nothing: a put that is
// not next in its order can only change nothing, or not be linearized yet when it has no such step. Puts and
// deletes without flags are treated as before.

import (
	"sort"

	"github.com/anishathalye/porcupine"
)

// versionSet is a set of versions; a nil set is empty.
type versionSet struct{ m map[uint64]bool }

func (s *versionSet) has(v uint64) bool { return s != nil && s.m[v] }

// restrictUnknownOps returns ops with the indeterminate puts and deletes marked input.Applied where the key shows
// that one took effect and, on the puts, with Taken, Pin and Rank set where the recorded results allow it. ops is
// not modified.
func restrictUnknownOps(ops []porcupine.Operation) []porcupine.Operation {
	type seenAt struct {
		ver  uint64 // a version that completed gets returned the value with
		many bool   // and they returned it with more than one version
	}
	type keyInfo struct {
		puts       map[uint64]int    // value -> number of puts of the key with that value
		returned   map[uint64]seenAt // value -> where completed gets returned it
		taken      *versionSet       // versions returned by completed puts and deletes
		maxVer     uint64            // highest version any completed operation returned
		gap        bool              // some version up to maxVer went to no completed put or delete
		deletes    bool              // the key has a delete, completed or not
		other      bool              // the key has an operation that is none of get, put and del: its operations get no flags
		unobserved []int             // indexes of ops: indeterminate puts whose value no completed get returned
	}
	hot := map[string]bool{} // keys with an indeterminate put or delete: the only ones that need facts
	for _, op := range ops {
		if in := op.Input.(input); op.Output.(output).Status == "UNKNOWN" && (in.Op == "put" || in.Op == "del") {
			hot[in.Key] = true
		}
	}
	if len(hot) == 0 {
		return ops
	}
	keys := map[string]*keyInfo{}
	get := func(k string) *keyInfo {
		ki := keys[k]
		if ki == nil {
			ki = &keyInfo{puts: map[uint64]int{}, returned: map[uint64]seenAt{}, taken: &versionSet{m: map[uint64]bool{}}}
			keys[k] = ki
		}
		return ki
	}
	for _, op := range ops {
		in, out := op.Input.(input), op.Output.(output)
		if !hot[in.Key] {
			continue
		}
		ki := get(in.Key)
		if out.Status == "OK" {
			ki.maxVer = max(ki.maxVer, out.Ver)
		}
		switch in.Op {
		case "put":
			ki.puts[in.Val]++
			if out.Status == "OK" {
				ki.taken.m[out.Ver] = true
			}
		case "get":
			if out.Status == "OK" {
				if at, ok := ki.returned[out.Val]; !ok {
					ki.returned[out.Val] = seenAt{ver: out.Ver}
				} else if at.ver != out.Ver {
					ki.returned[out.Val] = seenAt{ver: at.ver, many: true}
				}
			}
		case "del":
			ki.deletes = true
			if out.Status == "OK" {
				ki.taken.m[out.Ver] = true
			}
		default:
			// step() has no answer to such an operation, so the history is not linearizable whatever is done
			// to the indeterminate ones; what the arguments above say about versions is not meant for it
			ki.other = true
		}
	}
	for _, ki := range keys {
		held := uint64(0)
		for v := range ki.taken.m {
			if v >= 1 && v <= ki.maxVer {
				held++
			}
		}
		ki.gap = held < ki.maxVer
	}
	res := append([]porcupine.Operation(nil), ops...)
	for i, op := range res {
		in := op.Input.(input)
		if op.Output.(output).Status != "UNKNOWN" || (in.Op != "put" && in.Op != "del") {
			continue
		}
		ki := keys[in.Key]
		if ki.other {
			continue
		}
		in.Applied = ki.gap
		if in.Op == "put" {
			if !ki.deletes {
				in.Taken = ki.taken
			}
			if !in.Cond {
				switch at, seen := ki.returned[in.Val]; {
				case !seen:
					ki.unobserved = append(ki.unobserved, i)
				case !at.many && ki.puts[in.Val] == 1:
					in.Pin = at.ver
				}
			}
		}
		res[i].Input = in
	}
	for _, ki := range keys {
		if len(ki.unobserved) < 2 {
			continue
		}
		sort.SliceStable(ki.unobserved, func(a, b int) bool { return res[ki.unobserved[a]].Call < res[ki.unobserved[b]].Call })
		for rank, i := range ki.unobserved {
			in := res[i].Input.(input)
			in.Rank = rank + 1
			res[i].Input = in
		}
	}
	return res
}
