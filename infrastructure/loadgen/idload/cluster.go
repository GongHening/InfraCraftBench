package main

// idload cluster-history: Jepsen-style histories against a replicated F1 service (F1-D4 and deeper).
//
// Every client is one goroutine with its own connection and a random session ClientId. It issues
// one operation at a time (Poisson-paced to the total --rate) and follows the family retry rule
// (kvp.md Section 5): NOT_LEADER is definite, so the operation is resent to LeaderHint (or to the
// next node when the hint is empty); TIMEOUT, UNAVAILABLE, a broken connection or an attempt
// timeout leave the outcome open, so reads are resent and writes are resent as the same session
// write (same ClientId and Seq) until a definite answer arrives or --op-deadline passes. The
// history records each logical operation once. An operation with a possible unresolved
// effect is :info. A failed connection setup or definite rejection alone has no effect.
// A retried session write is one operation however often it was sent, which is what the
// kv-session model checks (idcheck --model kv-session). Completions record the answering node.

import (
	"bufio"
	crand "crypto/rand"
	"encoding/binary"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"infracraftbench/tools/internal/kvp"
	"infracraftbench/tools/internal/workload"
)

type clusterClient struct {
	s          *kvp.Schema
	addrs      []string
	target     int // index into addrs
	nc         net.Conn
	br         *bufio.Reader
	rid        uint64
	clientID   uint64
	seq        uint64
	rng        *rand.Rand
	attemptTO  time.Duration
	lastVer    map[int]uint64
	redirects  int64
	reconnects int64
	unexpected map[string]int64
	connectTO  time.Duration
}

func (c *clusterClient) close() {
	if c.nc != nil {
		c.nc.Close()
		c.nc = nil
	}
}

func (c *clusterClient) next() {
	c.close()
	c.target = (c.target + 1) % len(c.addrs)
}

func (c *clusterClient) redirect(hint string) {
	c.close()
	c.redirects++
	for i, a := range c.addrs {
		if a == hint {
			c.target = i
			return
		}
	}
	c.target = (c.target + 1) % len(c.addrs)
}

// connect dials the current target and completes HELLO.
func (c *clusterClient) connect() error {
	if c.nc != nil {
		return nil
	}
	nc, err := net.DialTimeout("tcp", c.addrs[c.target], c.connectTO)
	if err != nil {
		return err
	}
	nc.(*net.TCPConn).SetNoDelay(true)
	br := bufio.NewReaderSize(nc, 64<<10)
	nc.SetDeadline(time.Now().Add(c.attemptTO))
	if _, err := nc.Write(c.s.Append(nil, 0, &kvp.Request{Op: "HELLO"})); err != nil {
		nc.Close()
		return err
	}
	r, _, err := c.s.ReadResponse(br, nil)
	if err != nil || r.Status != "OK" {
		nc.Close()
		return fmt.Errorf("HELLO: %v %v", err, r)
	}
	c.nc, c.br = nc, br
	c.reconnects++
	return nil
}

// attempt sends req once to the current target and waits for its response.
func (c *clusterClient) attempt(req *kvp.Request) (*kvp.Response, error) {
	if err := c.connect(); err != nil {
		return nil, err
	}
	c.rid++
	c.nc.SetDeadline(time.Now().Add(c.attemptTO))
	if _, err := c.nc.Write(c.s.Append(nil, c.rid, req)); err != nil {
		return nil, err
	}
	for {
		r, _, err := c.s.ReadResponse(c.br, nil)
		if err != nil {
			return nil, err
		}
		if r.RID == c.rid { // responses to abandoned earlier attempts are skipped
			return r, nil
		}
	}
}

func cmdClusterHistory(args []string) error {
	fs := flag.NewFlagSet("cluster-history", flag.ExitOnError)
	kvpPath := fs.String("kvp", "", "kvp.json of the variant")
	epPath := fs.String("endpoints", "", "endpoints file (every node's kv address)")
	nkeys := fs.Int("keys", 100, "number of keys")
	nclients := fs.Int("clients", 32, "concurrent clients (one connection and one ClientId each)")
	dur := fs.Duration("duration", 60*time.Second, "how long to issue operations")
	stdinStop := fs.Bool("stop-on-stdin", false, "end scheduling at stdin EOF, drain pending operations, then do final reads")
	seed := fs.Uint64("seed", 1, "seed")
	mixFlag := fs.String("mix", "get=0.5,put=0.3,cas=0.1,del=0.05,cdel=0.05", "operation mix")
	valBytes := fs.Int("value-bytes", 64, "value size (>= 8; the first 8 bytes carry a unique id)")
	keyPrefix := fs.String("key-prefix", "c", "key prefix")
	zipf := fs.Float64("zipf", 0.9, "zipfian exponent over keys (0 = uniform)")
	outPath := fs.String("out", "history.jsonl", "output JSONL")
	rate := fs.Float64("rate", 1000, "total operations per second across all clients")
	opDeadline := fs.Duration("op-deadline", 15*time.Second, "stop retrying an operation after this long")
	attemptTO := fs.Duration("attempt-timeout", 1*time.Second, "per-attempt response timeout")
	finalRead := fs.Bool("final-read", false, "after the run, read every key once (recorded in the same history)")
	sessions := fs.Bool("sessions", true, "send writes as session writes (SESSION flag)")
	fs.Parse(args)

	s, err := kvp.Load(*kvpPath)
	if err != nil {
		return err
	}
	addrs, err := kvAddrs(*epPath)
	if err != nil {
		return err
	}
	if *valBytes < 8 {
		*valBytes = 8
	}
	names, cum := parseMix(*mixFlag)
	f, err := os.Create(*outPath)
	if err != nil {
		return err
	}
	defer f.Close()
	var ts unix.Timespec
	unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts)
	baseMono := ts.Nano() - int64(time.Since(base)) // CLOCK_MONOTONIC at idload's time origin
	hw := &histWriter{w: bufio.NewWriterSize(f, 1<<20)}
	keys := make([]string, *nkeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s%06d", *keyPrefix, i)
	}
	var chooser workload.KeyChooser
	if *zipf > 0 {
		chooser = workload.NewZipfian(*nkeys, *zipf, true)
	}
	var nextVal, nextProc atomic.Uint64
	stats := struct {
		sync.Mutex
		byType map[string]int64
	}{byType: map[string]int64{}}
	// Each invocation opens new sessions, so its ClientIds are random (KVP 1.9): a later run with
	// the same --seed against the same deployment must not look like retries of this one. The salt
	// keeps the seeded draw, so the operation stream is still a function of --seed.
	var saltb [8]byte
	if _, err := crand.Read(saltb[:]); err != nil {
		return err
	}
	salt := binary.BigEndian.Uint64(saltb[:])
	st := newStopper()
	timer := time.AfterFunc(*dur, func() { st.stop("max-duration") })
	defer timer.Stop()
	if *stdinStop {
		go st.stopOnEOF(os.Stdin)
	}
	perClient := *rate / float64(*nclients)
	var wg sync.WaitGroup
	for ci := 0; ci < *nclients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(*seed, uint64(ci)+1000))
			cid := (rng.Uint64() ^ salt) | 1
			c := &clusterClient{s: s, addrs: addrs, target: ci % len(addrs), clientID: cid, rng: rng,
				attemptTO: *attemptTO, connectTO: *attemptTO, lastVer: map[int]uint64{}, unexpected: map[string]int64{}}
			h := &histConn{rng: rng, keys: keys, chooser: chooser, names: names, cum: cum, valBytes: *valBytes,
				nextVal: &nextVal, lastVer: c.lastVer}
			counts := map[string]int64{}
			proc := int64(nextProc.Add(1))
			nextAt := now()
			for !st.stopped() {
				nextAt += int64(rng.ExpFloat64() / perClient * 1e9)
				if d := nextAt - now(); d > 0 {
					select {
					case <-time.After(time.Duration(d)):
					case <-st.ch:
						continue
					}
				}
				op := h.newOp(proc)
				if *sessions && op.f != "get" {
					c.seq++
				}
				typ := c.run(op, *sessions, keys, h, hw, *opDeadline, counts)
				if typ == "info" {
					proc = int64(nextProc.Add(1)) // a crashed process never invokes again (Jepsen rule)
				}
			}
			c.close()
			stats.Lock()
			for k, v := range counts {
				stats.byType[k] += v
			}
			stats.byType["redirects"] += c.redirects
			stats.byType["connections"] += c.reconnects
			for k, v := range c.unexpected {
				stats.byType["unexpected:"+k] += v
			}
			stats.Unlock()
		}(ci)
	}
	wg.Wait()
	if *finalRead {
		c := &clusterClient{s: s, addrs: addrs, attemptTO: 2 * time.Second, connectTO: 2 * time.Second,
			rng: rand.New(rand.NewPCG(*seed, 999)), lastVer: map[int]uint64{}, unexpected: map[string]int64{}}
		h := &histConn{keys: keys, valBytes: *valBytes}
		n := int64(0)
		for k := range keys {
			op := &histOp{f: "get", key: k, process: int64(nextProc.Add(1))}
			if c.run(op, false, keys, h, hw, 60*time.Second, stats.byType) == "ok" {
				n++
			}
		}
		c.close()
		stats.byType["final_reads"] = n
	}
	hw.mu.Lock()
	hw.w.Flush()
	hw.mu.Unlock()
	return writeJSON("", map[string]any{"history": *outPath, "events": hw.idx, "counts": stats.byType,
		"base_monotonic_ns": baseMono, "clients": *nclients, "nodes": addrs, "stopped_by": st.why()})
}

// run executes one logical operation to a definite outcome or the deadline, recording it once;
// it returns the completion type (ok, fail or info).
func (c *clusterClient) run(op *histOp, sessions bool, keys []string, h *histConn, hw *histWriter,
	deadline time.Duration, counts map[string]int64) string {
	req := kvp.Request{Key: []byte(keys[op.key])}
	val := map[string]any{}
	switch op.f {
	case "get":
		req.Op = "GET"
	case "put":
		req.Op = "PUT"
		req.Value = h.value(op.val)
		req.Cond, req.Expected = op.cond, op.expected
		val["v"] = op.val
	case "del":
		req.Op = "DELETE"
		req.Cond, req.Expected = op.cond, op.expected
	}
	if op.cond {
		val["expected"] = op.expected
	}
	if sessions && op.f != "get" {
		req.Session, req.ClientID, req.Seq = true, c.clientID, c.seq
		val["client_id"], val["seq"] = fmt.Sprint(c.clientID), c.seq
	}
	op.call = now()
	hw.emit(hevent{Time: op.call, Process: op.process, Type: "invoke", F: op.f, Key: keys[op.key], Value: val})
	end := time.Now().Add(deadline)
	attempts := 0
	why := "deadline"
	uncertain := false
	for time.Now().Before(end) {
		attempts++
		before := c.rid
		r, err := c.attempt(&req)
		if err != nil {
			// A failed dial or HELLO never sent the operation.
			uncertain = uncertain || c.rid != before
			why = "no answer: " + err.Error()
			c.next()
			time.Sleep(time.Duration(20+c.rng.IntN(80)) * time.Millisecond)
			continue
		}
		switch r.Status {
		case "NOT_LEADER":
			why = r.Status
			c.redirect(r.LeaderHint)
			if r.LeaderHint == "" {
				time.Sleep(time.Duration(20+c.rng.IntN(80)) * time.Millisecond)
			}
			continue
		case "TIMEOUT", "UNAVAILABLE":
			uncertain = true
			why = r.Status
			c.next() // this node may be cut off from the others: ask the next one (FAQ-16)
			time.Sleep(time.Duration(20+c.rng.IntN(80)) * time.Millisecond)
			continue
		case "OVERLOADED":
			why = r.Status
			time.Sleep(time.Duration(50+c.rng.IntN(150)) * time.Millisecond)
			continue
		}
		at := now()
		node := c.addrs[c.target]
		ev := hevent{Time: at, Process: op.process, F: op.f, Key: keys[op.key], Value: map[string]any{}}
		switch r.Status {
		case "OK":
			ev.Type = "ok"
			ev.Value["status"] = "OK"
			ev.Value["version"] = r.Version
			if op.f == "get" {
				ev.Value["v"] = valueID(r.Value, h.valBytes)
			}
			c.lastVer[op.key] = r.Version
		case "NOT_FOUND", "VERSION_MISMATCH":
			ev.Type = "ok"
			ev.Value["status"] = r.Status
			if r.Status == "NOT_FOUND" {
				c.lastVer[op.key] = 0
			}
		case "NO_SPACE":
			ev.Type = "fail"
			ev.Error = r.Status
		default:
			// A definite rejection cannot explain a later write. An earlier
			// attempt whose outcome is still unknown could have had an effect.
			ev.Type = "info"
			if c.s.Definite[r.Status] && !uncertain {
				ev.Type = "fail"
			}
			ev.Error = r.Status
			c.unexpected[r.Status]++
		}
		ev.Value["node"] = node
		ev.Value["attempts"] = attempts
		counts[ev.Type]++
		hw.emit(ev)
		return ev.Type
	}
	typ := "fail"
	if uncertain {
		typ = "info"
	}
	hw.emit(hevent{Time: now(), Process: op.process, Type: typ, F: op.f, Key: keys[op.key], Error: why,
		Value: map[string]any{"attempts": attempts}})
	counts[typ]++
	return typ
}
