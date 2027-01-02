// Command idcheck checks histories recorded by idload.
//
//	idcheck linearizability --model kv-versioned --history h.jsonl [--timeout 60s] [--out r.json] [--viz v.html] [--no-prune]
//
// The kv-versioned model is the data model of interfaces/kvp.md Section 1:
// versioned keys, conditional writes, tombstones that keep their version and
// may be reclaimed (version restarts at 1) once they are at least 60 s old.
// Histories are Jepsen-style JSONL: invoke/ok/fail/info events per process.
// fail = definitely no effect (dropped); info = unknown outcome (may or may
// not have taken effect, at any time after the invocation).
//
// Before the check, the indeterminate (info) operations are prepared so that the search stays small, without
// changing the verdict: the indeterminate puts of a key whose completed operations show that none of them
// can have been seen are dropped (prune.go), and the others are told what the recorded results already say
// about them (unknown.go). The result reports how many were dropped (unknown_dropped, keys_pruned).
// --no-prune checks the history as recorded.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"sort"
	"time"

	"github.com/anishathalye/porcupine"
)

const reclaimNs = int64(60 * time.Second)

type event struct {
	Index   int64  `json:"index"`
	Time    int64  `json:"time"`
	Process int64  `json:"process"`
	Type    string `json:"type"`
	F       string `json:"f"`
	Key     string `json:"key"`
	// Full-value fingerprints and versions use all 64 bits. Decoding a
	// generic JSON object through float64 would round distinct values together.
	Value struct {
		V        uint64  `json:"v"`
		Version  uint64  `json:"version"`
		Expected *uint64 `json:"expected"`
		Status   string  `json:"status"`
	} `json:"value"`
	Error string `json:"error"`
}

type input struct {
	Op   string
	Key  string
	Val  uint64
	Cond bool
	Exp  uint64
	Call int64

	// Set by restrictUnknownOps (unknown.go) on indeterminate operations.
	Applied bool        // takes effect whenever it is linearized (it has no step that changes nothing)
	Rank    int         // puts: 1 + position in the order in which interchangeable puts are linearized, or 0
	Pin     uint64      // puts: the only version the put can have taken effect as, or 0
	Taken   *versionSet // puts: versions that completed puts returned; the put took none of them
}

type output struct {
	Status string // OK, NOT_FOUND, VERSION_MISMATCH, UNKNOWN
	Ver    uint64
	Val    uint64
	Ret    int64
}

type state struct {
	Live         bool
	Ver          uint64
	Val          uint64
	NonLiveSince int64
	At           int64 // earliest possible time of this prefix of the linearization
	Next         int   // interchangeable indeterminate puts linearized so far (input.Rank)
}

func main() {
	if len(os.Args) < 2 || os.Args[1] != "linearizability" {
		fmt.Fprintln(os.Stderr, "usage: idcheck linearizability --model kv-versioned --history FILE [--timeout D] [--out FILE] [--viz FILE] [--no-prune]")
		os.Exit(2)
	}
	fs := flag.NewFlagSet("linearizability", flag.ExitOnError)
	model := fs.String("model", "kv-versioned", "model: kv-versioned, or kv-session for histories of idload cluster-history")
	histPath := fs.String("history", "", "JSONL history")
	timeout := fs.Duration("timeout", 60*time.Second, "check time limit; on expiry the result is Unknown")
	outPath := fs.String("out", "", "write the JSON result here (default stdout)")
	vizPath := fs.String("viz", "", "write an HTML visualization here when the history is not linearizable")
	noPrune := fs.Bool("no-prune", false, "check the indeterminate operations as recorded (no dropping, no restrictions)")
	fs.Parse(os.Args[2:])
	// kv-session (F1-D4+) is the kv-versioned data model over histories in which every session write
	// appears once however often the client resent it (idload cluster-history), so a write that took
	// effect twice shows up as an impossible version sequence.
	if *model != "kv-versioned" && *model != "kv-session" {
		fail(fmt.Errorf("unknown model %q", *model))
	}
	ops, stats, err := load(*histPath)
	if err != nil {
		fail(err)
	}
	nm := kvModel()
	m := nm.ToModel()
	t0 := time.Now()
	checked, pst := ops, pruneStats{}
	if !*noPrune {
		checked, pst = prepare(ops)
	}
	res, info := porcupine.CheckOperationsVerbose(m, checked, *timeout)
	out := map[string]any{
		"model":           *model,
		"result":          string(res),
		"operations":      len(ops),
		"keys":            stats.keys,
		"info_ops":        stats.info,
		"fail_ops":        stats.fail,
		"unknown_ops":     stats.info,
		"unknown_dropped": pst.dropped,
		"keys_pruned":     pst.keys,
		"elapsed_s":       time.Since(t0).Seconds(),
	}
	if res == porcupine.Illegal && *vizPath != "" {
		if err := porcupine.VisualizePath(m, info, *vizPath); err == nil {
			out["visualization"] = *vizPath
		}
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	b = append(b, '\n')
	if *outPath != "" {
		if err := os.WriteFile(*outPath, b, 0o644); err != nil {
			fail(err)
		}
	} else {
		os.Stdout.Write(b)
	}
}

// prepare turns the operations of a history into the ones that are checked. The indeterminate puts that cannot
// matter are dropped (prune.go); the other indeterminate puts and deletes get the restrictions that the recorded
// results allow (unknown.go). None of this changes the verdict. A history without indeterminate operations is
// checked as it is. So is one in which an indeterminate operation does not stay open until after the last
// invocation, which load makes sure of: the arguments for the reductions need it.
func prepare(ops []porcupine.Operation) ([]porcupine.Operation, pruneStats) {
	unknown, open := scanIndeterminate(ops)
	if unknown == 0 || !open {
		return ops, pruneStats{unknown: unknown}
	}
	kept, st := pruneUnknownPuts(ops)
	return restrictUnknownOps(kept), st
}

// scanIndeterminate counts the indeterminate operations and says whether no operation has to come after any of
// them: each returns no earlier than the last invocation. (An "ok" event whose status is UNKNOWN would be an
// indeterminate operation that returns when it is recorded; no recorder writes that.)
func scanIndeterminate(ops []porcupine.Operation) (unknown int, openEnded bool) {
	lastCall, firstReturn := int64(math.MinInt64), int64(math.MaxInt64)
	for _, op := range ops {
		lastCall = max(lastCall, op.Call)
		if op.Output.(output).Status == "UNKNOWN" {
			unknown++
			firstReturn = min(firstReturn, op.Return)
		}
	}
	return unknown, firstReturn >= lastCall
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "idcheck:", err)
	os.Exit(1)
}

type loadStats struct{ keys, info, fail int }

func load(path string) ([]porcupine.Operation, loadStats, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, loadStats{}, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	type inv struct {
		in  input
		cid int
	}
	pending := map[int64]inv{}
	var ops []porcupine.Operation
	var st loadStats
	keys := map[string]bool{}
	var maxTime int64
	clients := map[int64]int{}
	for sc.Scan() {
		var e event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, st, fmt.Errorf("bad history line: %w", err)
		}
		if e.Time > maxTime {
			maxTime = e.Time
		}
		if e.Process < 0 || e.F == "" {
			continue // nemesis and other annotations
		}
		switch e.Type {
		case "invoke":
			in := input{Op: e.F, Key: e.Key, Call: e.Time, Val: e.Value.V}
			if e.Value.Expected != nil {
				in.Cond, in.Exp = true, *e.Value.Expected
			}
			cid, ok := clients[e.Process]
			if !ok {
				cid = len(clients)
				clients[e.Process] = cid
			}
			pending[e.Process] = inv{in: in, cid: cid}
			keys[e.Key] = true
		case "ok", "fail", "info":
			p, ok := pending[e.Process]
			if !ok {
				return nil, st, fmt.Errorf("completion without invocation: process %d index %d", e.Process, e.Index)
			}
			delete(pending, e.Process)
			switch e.Type {
			case "fail":
				st.fail++
				continue
			case "info":
				st.info++
				ops = append(ops, porcupine.Operation{ClientId: p.cid, Input: p.in, Call: p.in.Call,
					Output: output{Status: "UNKNOWN"}, Return: -1})
				continue
			}
			o := output{Status: e.Value.Status, Ret: e.Time, Ver: e.Value.Version, Val: e.Value.V}
			ops = append(ops, porcupine.Operation{ClientId: p.cid, Input: p.in, Call: p.in.Call, Output: o, Return: e.Time})
		}
	}
	if err := sc.Err(); err != nil {
		return nil, st, err
	}
	for _, p := range pending { // invoked but never completed: unknown outcome
		st.info++
		ops = append(ops, porcupine.Operation{ClientId: p.cid, Input: p.in, Call: p.in.Call,
			Output: output{Status: "UNKNOWN"}, Return: -1})
	}
	// Unknown operations stay open until after the last event.
	for i := range ops {
		if ops[i].Return == -1 {
			ops[i].Return = maxTime + 1
			ops[i].Output = output{Status: "UNKNOWN", Ret: ops[i].Return}
		}
	}
	st.keys = len(keys)
	return ops, st, nil
}

func kvModel() porcupine.NondeterministicModel {
	return porcupine.NondeterministicModel{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			by := map[string][]porcupine.Operation{}
			for _, op := range history {
				k := op.Input.(input).Key
				by[k] = append(by[k], op)
			}
			keys := make([]string, 0, len(by))
			for k := range by {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			out := make([][]porcupine.Operation, 0, len(keys))
			for _, k := range keys {
				out = append(out, by[k])
			}
			return out
		},
		Init: func() []interface{} { return []interface{}{state{}} },
		Step: func(s, i, o interface{}) []interface{} {
			return step(s.(state), i.(input), o.(output))
		},
		Equal: func(a, b interface{}) bool { return a.(state) == b.(state) },
		Hash: func(s interface{}) uint64 {
			x := s.(state)
			h := fnv.New64a()
			fmt.Fprintf(h, "%v|%d|%d|%d|%d|%d", x.Live, x.Ver, x.Val, x.NonLiveSince, x.At, x.Next)
			return h.Sum64()
		},
		DescribeOperation: func(i, o interface{}) string {
			in, out := i.(input), o.(output)
			s := in.Op + "(" + in.Key
			if in.Op == "put" {
				s += fmt.Sprintf(", v=%d", in.Val)
			}
			if in.Cond {
				s += fmt.Sprintf(", expected=%d", in.Exp)
			}
			s += ") -> " + out.Status
			if out.Status == "OK" && in.Op == "get" {
				s += fmt.Sprintf(" version=%d v=%d", out.Ver, out.Val)
			} else if out.Status == "OK" {
				s += fmt.Sprintf(" version=%d", out.Ver)
			}
			return s
		},
		DescribeState: func(s interface{}) string {
			x := s.(state)
			if !x.Live {
				return fmt.Sprintf("not live (version %d)", x.Ver)
			}
			return fmt.Sprintf("live version=%d v=%d", x.Ver, x.Val)
		},
	}
}

func step(st state, in input, out output) []interface{} {
	// Reclaiming a tombstone can force a write to take effect later than
	// its invocation. Every operation placed after it (including a GET that
	// first sees an unacknowledged write) must still fit before its reply.
	st.At = max(st.At, in.Call)
	if st.At > out.Ret {
		return nil
	}
	match := uint64(0)
	if st.Live {
		match = st.Ver
	}
	unknown := out.Status == "UNKNOWN"
	keep := []interface{}{st}
	switch in.Op {
	case "get":
		if unknown {
			return keep
		}
		if !st.Live {
			if out.Status == "NOT_FOUND" {
				return keep
			}
			return nil
		}
		if out.Status == "OK" && out.Ver == st.Ver && out.Val == st.Val {
			return keep
		}
		return nil
	case "put":
		if in.Cond && in.Exp != match {
			if unknown || out.Status == "VERSION_MISMATCH" {
				return keep
			}
			return nil
		}
		cands := []state{{Live: true, Ver: st.Ver + 1, Val: in.Val, At: st.At, Next: st.Next}}
		if !st.Live && st.Ver > 0 && out.Ret-st.NonLiveSince >= reclaimNs {
			cands = append(cands, state{Live: true, Ver: 1, Val: in.Val, Next: st.Next,
				At: max(st.At, st.NonLiveSince+reclaimNs)})
		}
		if unknown {
			// interchangeable puts take effect in a fixed order (unknown.go)
			inOrder := in.Rank == 0 || st.Next == in.Rank-1
			next := st.Next
			if in.Rank > 0 {
				next++
			}
			res := make([]interface{}, 0, 3)
			if !in.Applied {
				res = append(res, st)
			}
			for _, cand := range cands {
				if inOrder && (in.Pin == 0 || in.Pin == cand.Ver) && !in.Taken.has(cand.Ver) {
					cand.Next = next
					res = append(res, cand)
				}
			}
			return res
		}
		if out.Status != "OK" {
			return nil
		}
		for _, cand := range cands {
			if out.Ver == cand.Ver {
				return []interface{}{cand}
			}
		}
		return nil
	case "del":
		if in.Cond && in.Exp != match {
			if unknown || out.Status == "VERSION_MISMATCH" {
				return keep
			}
			return nil
		}
		if !st.Live {
			if unknown || out.Status == "NOT_FOUND" {
				return keep
			}
			return nil
		}
		next := state{Live: false, Ver: st.Ver + 1, NonLiveSince: st.At, At: st.At, Next: st.Next}
		if unknown {
			if in.Applied {
				return []interface{}{next}
			}
			return []interface{}{st, next}
		}
		if out.Status == "OK" && out.Ver == st.Ver+1 {
			return []interface{}{next}
		}
		return nil
	}
	return nil
}
