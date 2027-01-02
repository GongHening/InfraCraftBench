// Command idload is the InfraCraftBench F1 load generator.
//
//	idload run      open-loop load from a named workload; latency summary (JSON)
//	idload fill     the workload's load phase only (write every key once)
//	idload history  closed-loop concurrent clients; Jepsen-style JSONL history for idcheck
//	idload cluster-history  sessions and redirects against a replicated service (F1-D4+; cluster.go)
//	idload cluster-load     open-loop named workload against a replicated service, with sessions,
//	                        redirects and a per-request ledger (F1-D4+; clusterload.go)
//
// Latencies are measured from each request's scheduled send time (open loop),
// so a stalled server cannot hide queueing delay (coordinated omission).
package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"golang.org/x/sys/unix"

	"infracraftbench/tools/internal/kvp"
	"infracraftbench/tools/internal/workload"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: idload run|fill|history|cluster-history|cluster-load [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = cmdRun(os.Args[2:], false)
	case "fill":
		err = cmdRun(os.Args[2:], true)
	case "history":
		err = cmdHistory(os.Args[2:])
	case "cluster-history":
		err = cmdClusterHistory(os.Args[2:])
	case "cluster-load":
		err = cmdClusterLoad(os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "idload:", err)
		os.Exit(1)
	}
}

// ---------------------------------------------------------------- shared

type endpoints struct {
	Services map[string][]string `json:"services"`
}

func kvAddrs(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var e endpoints
	if err := json.Unmarshal(raw, &e); err != nil {
		return nil, err
	}
	if len(e.Services["kv"]) == 0 {
		return nil, fmt.Errorf("%s lists no kv endpoint", path)
	}
	return e.Services["kv"], nil
}

var base = time.Now()

func now() int64 { return int64(time.Since(base)) }

type pending struct {
	class   int
	sched   int64
	sent    int64
	key     int
	slot    int // value pool index
	measure bool
	waited  bool // had to wait for a free in-flight slot: the server is behind
	counted bool // progress log has counted this frame as sent
	req     kvp.Request
	version uint64
}

type conn struct {
	s        *kvp.Schema
	nc       net.Conn
	bw       *bufio.Writer
	br       *bufio.Reader
	queue    chan *pending
	sem      chan struct{}
	mu       sync.Mutex
	inflight map[uint64]*pending
	verify   *keyVerifier
	progress *progressLog
	nextRID  uint64
	broken   atomic.Bool
	closing  atomic.Bool   // we are closing it ourselves (end of the run)
	dead     chan struct{} // closed when the reader stops: no response will come any more
}

func dial(s *kvp.Schema, addr string, maxInFlight int) (*conn, error) {
	nc, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		return nil, err
	}
	nc.(*net.TCPConn).SetNoDelay(true)
	c := &conn{s: s, nc: nc, bw: bufio.NewWriterSize(nc, 256<<10), br: bufio.NewReaderSize(nc, 256<<10),
		queue: make(chan *pending, 1<<16), sem: make(chan struct{}, maxInFlight), inflight: map[uint64]*pending{},
		dead: make(chan struct{})}
	// HELLO, synchronously.
	b := s.Append(nil, 0, &kvp.Request{Op: "HELLO"})
	if _, err := nc.Write(b); err != nil {
		return nil, err
	}
	nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	r, _, err := s.ReadResponse(c.br, nil)
	if err != nil {
		return nil, fmt.Errorf("HELLO: %w", err)
	}
	if r.Status != "OK" {
		return nil, fmt.Errorf("HELLO answered %s", r.Status)
	}
	nc.SetReadDeadline(time.Time{})
	c.nextRID = 1
	return c, nil
}

// ---------------------------------------------------------------- run / fill

type classStats struct {
	confidenceStats
	Count     int64            `json:"count"`
	Wrong     int64            `json:"wrong"`
	Statuses  map[string]int64 `json:"statuses"`
	Timeouts  int64            `json:"timeouts"`
	Exceed    int64            `json:"exceed"`
	Corrected map[string]int64 `json:"corrected_us"`
	Uncorr    map[string]int64 `json:"uncorrected_us"`
	corrH     *hdr.Histogram
	uncH      *hdr.Histogram
}

type runSummary struct {
	MeasurementStart  int64         `json:"measurement_start_ns"`
	MeasurementEnd    int64         `json:"measurement_end_ns"`
	WarmupPuts        int64         `json:"warmup_puts"`
	WarmupPutOK       int64         `json:"warmup_put_ok"`
	PutWitnessKey     string        `json:"put_witness_key"`
	PutWitnessVersion uint64        `json:"put_witness_version"`
	VerifiedKeys      []verifiedKey `json:"verified_keys,omitempty"`
	KeyErrors         int           `json:"key_errors"`
	UncertainKeys     int           `json:"uncertain_keys"`
	verify            *keyVerifier
	Workload          string                 `json:"workload"`
	Rate              float64                `json:"rate"`
	WarmupS           float64                `json:"warmup_s"`
	WindowS           float64                `json:"window_s"`
	Seed              uint64                 `json:"seed"`
	Connections       int                    `json:"connections"`
	Sent              int64                  `json:"sent"`
	Measured          int64                  `json:"measured"`
	AchievedRate      float64                `json:"achieved_rate"`
	GoodRate          float64                `json:"achieved_ok_rate"` // OK and NOT_FOUND answers per second
	Classes           map[string]*classStats `json:"classes"`
	SendLagUs         map[string]int64       `json:"send_lag_us"`
	MixObserved       map[string]float64     `json:"mix_observed"`
	ThresholdsMs      map[string]float64     `json:"thresholds_ms"`
	LoaderOK          bool                   `json:"loader_ok"`
	LoaderProblem     []string               `json:"loader_problems"`
	LoadPhaseS        float64                `json:"load_phase_s"`
	BrokenConns       int                    `json:"broken_connections"`
	SlotWaits         int64                  `json:"slot_waits"` // measured requests that waited for an in-flight slot
}

// Publish the actual measurement window only after the load phase has
// completed. Python's monotonic_ns() uses the same Linux clock.
func (sum *runSummary) publishWindow(start, end int64, path string) error {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return err
	}
	origin := ts.Nano() - now()
	sum.MeasurementStart, sum.MeasurementEnd = origin+start, origin+end
	if path == "" {
		return nil
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".idload-window-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	err = json.NewEncoder(tmp).Encode(map[string]int64{
		"start_ns": sum.MeasurementStart, "end_ns": sum.MeasurementEnd,
	})
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// Called under the existing statistics lock. Only classes requested via
// --slo need exact samples. Histograms remain quantized diagnostics.
func (sum *runSummary) answer(op, status string, ns int64, key []byte, version uint64) {
	cl := sum.Classes[op]
	cl.Statuses[status]++
	if status == "WRONG_RESPONSE" {
		cl.Wrong++
	}
	if op == "PUT" && status == "OK" && version > sum.PutWitnessVersion {
		sum.PutWitnessKey, sum.PutWitnessVersion = string(key), version
	}
	if ms, track := sum.ThresholdsMs[op]; track {
		cl.samples.add(ns, status == "OK")
		if float64(ns) > ms*1e6 {
			cl.Exceed++
			if status != "OK" {
				cl.ExceedNonOK++
			}
		}
	}
}

func (sum *runSummary) finishClass(op string, cl *classStats) {
	cl.Corrected = pct(cl.corrH)
	cl.Uncorr = pct(cl.uncH)
	if _, track := sum.ThresholdsMs[op]; track {
		if err := cl.finish(cl.Count, cl.Timeouts, cl.Statuses["OK"]); err != nil {
			sum.LoaderOK = false
			sum.LoaderProblem = append(sum.LoaderProblem, fmt.Sprintf("%s latency samples: %v", op, err))
		}
	}
}

func cmdRun(args []string, fillOnly bool) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	kvpPath := fs.String("kvp", "", "kvp.json of the variant")
	epPath := fs.String("endpoints", "", "endpoints file")
	wlPath := fs.String("workload", "", "workload definition (WL-*.yaml)")
	rate := fs.Float64("rate", 0, "offered operations per second (open loop)")
	window := fs.Float64("window", -1, "measurement window in s (default: workload window_s)")
	warmup := fs.Float64("warmup", -1, "warm-up in s (default: workload warmup_s)")
	seed := fs.Uint64("seed", 1, "seed")
	conns := fs.Int("connections", 0, "override the workload's connection count")
	noLoad := fs.Bool("no-load-phase", false, "skip the load phase")
	slo := fs.String("slo", "", "per-class latency thresholds in ms, e.g. GET=5,PUT=5")
	keyPrefix := fs.String("key-prefix", "", "prefix prepended to every key (isolates runs sharing a server)")
	keyspace := fs.Int("keyspace", 0, "override the workload's key count")
	out := fs.String("out", "", "write the JSON summary here (default stdout)")
	timeout := fs.Duration("op-timeout", 10*time.Second, "a request without response after this long counts as a timeout")
	windowClock := fs.String("window-clock", "", "publish measurement start/end in CLOCK_MONOTONIC ns")
	verify := fs.Bool("verify-keys", false, "check GET/PUT versions and values on a fresh workload keyspace")
	versionsPath := fs.String("load-versions", "", "export preload versions from fill or import them with --no-load-phase --verify-keys")
	progressPath := fs.String("progress-jsonl", "", "stream open-loop GET/PUT counters with CLOCK_MONOTONIC timestamps")
	fs.Parse(args)

	s, err := kvp.Load(*kvpPath)
	if err != nil {
		return err
	}
	addrs, err := kvAddrs(*epPath)
	if err != nil {
		return err
	}
	wl, err := workload.Load(*wlPath)
	if err != nil {
		return err
	}
	if *conns > 0 {
		wl.Connections = *conns
	}
	if *keyspace > 0 {
		wl.Keyspace.Count = *keyspace
	}
	if *window < 0 {
		*window = wl.WindowS
	}
	if *warmup < 0 {
		*warmup = wl.WarmupS
	}
	thresholds := map[string]float64{}
	if *slo != "" {
		for _, kv := range strings.Split(*slo, ",") {
			var name string
			var ms float64
			if _, err := fmt.Sscanf(strings.Replace(kv, "=", " ", 1), "%s %g", &name, &ms); err != nil {
				return fmt.Errorf("bad -slo %q", kv)
			}
			if ms < 0 || math.IsNaN(ms) || math.IsInf(ms, 0) {
				return fmt.Errorf("bad -slo %q", kv)
			}
			thresholds[name] = ms
		}
	}
	rng := rand.New(rand.NewPCG(*seed, 0x1d10ad))
	values := makeValues(rng, wl.Values.Bytes, 1024)
	keys := make([][]byte, wl.Keyspace.Count)
	for i := range keys {
		keys[i] = append([]byte(*keyPrefix), wl.Key(i)...)
	}
	loaded := wl.LoadPhase.Enabled && !*noLoad
	if *versionsPath != "" && !((fillOnly && loaded) || (*verify && *noLoad && wl.LoadPhase.Enabled)) {
		return fmt.Errorf("--load-versions requires fill or a verified run with a separate load phase")
	}
	if *progressPath != "" && (fillOnly || wl.Loop == "closed") {
		return fmt.Errorf("--progress-jsonl requires an open-loop run")
	}
	if *verify || *progressPath != "" {
		for _, op := range wl.NewMix().Names() {
			if op != "GET" && op != "PUT" {
				return fmt.Errorf("key verification and progress counters support GET and PUT only")
			}
			if *verify && op == "GET" && (!wl.LoadPhase.Enabled || wl.Loop == "closed") {
				return fmt.Errorf("--verify-keys requires preloaded open-loop GETs")
			}
		}
	}
	var versions []uint64
	if (*verify || *versionsPath != "") && wl.LoadPhase.Enabled {
		versions = make([]uint64, len(keys))
		if !loaded {
			if *versionsPath == "" {
				return fmt.Errorf("--verify-keys requires --load-versions when skipping a named preload")
			}
			if err := readVersions(*versionsPath, *seed, versions); err != nil {
				return err
			}
		}
	}

	cs := make([]*conn, wl.Connections)
	for i := range cs {
		if cs[i], err = dial(s, addrs[i%len(addrs)], wl.MaxInFlightPerConnection); err != nil {
			return fmt.Errorf("connection %d: %w", i, err)
		}
	}
	sum := &runSummary{Workload: wl.Name, Rate: *rate, WarmupS: *warmup, WindowS: *window, Seed: *seed,
		Connections: wl.Connections, Classes: map[string]*classStats{}, ThresholdsMs: thresholds, LoaderOK: true}

	if loaded {
		t0 := time.Now()
		if err := loadPhase(s, cs, keys, values, versions); err != nil {
			return fmt.Errorf("load phase: %w", err)
		}
		sum.LoadPhaseS = time.Since(t0).Seconds()
	}
	if fillOnly {
		if *versionsPath != "" {
			if err := saveVersions(*versionsPath, *seed, versions); err != nil {
				return err
			}
		}
		return writeJSON(*out, map[string]any{"filled_keys": len(keys), "seconds": sum.LoadPhaseS})
	}
	if *verify {
		sum.verify = newKeyVerifier(len(keys), len(values), versions)
	}
	if wl.Loop == "closed" {
		return runClosed(s, cs, wl, keys, values, rng, sum, *warmup, *window, *out, *timeout, *windowClock)
	}
	if *rate <= 0 {
		return fmt.Errorf("-rate is required")
	}

	mix := wl.NewMix()
	for _, n := range mix.Names() {
		sum.Classes[n] = newClassStats()
		sum.Classes[n].samples.dir = filepath.Dir(*out)
	}
	classNames := mix.Names()
	var mu sync.Mutex
	// Requests created and not yet recorded, wherever they are: queued, in the writer's
	// hands (taken off the queue, not yet in flight) or in flight. Warm-up requests too.
	var outstanding atomic.Int64
	lagH := hdr.New(1, 60_000_000, 3)
	var measured, sent, slotWaits atomic.Int64
	windowStart := int64(0)
	var good atomic.Int64 // OK and NOT_FOUND answers in the window
	var wg sync.WaitGroup
	var progress *progressLog

	pool := make(map[string]int, len(values))
	for i, v := range values {
		pool[string(v)] = i
	}
	// A response that cannot come from this workload's writes (for example a stub
	// answering fixed values) is wrong: performance only counts for real work.
	validate := func(p *pending, r *kvp.Response) bool {
		if r.Status != "OK" {
			return true
		}
		switch r.Op {
		case "GET":
			var ok bool
			p.slot, ok = pool[string(r.Value)]
			return ok && r.Version >= 1
		case "PUT":
			return r.Version >= 1 && (!loaded || r.Version >= 2)
		case "SCAN":
			if loaded && len(r.Entries) == 0 {
				return false // the load phase wrote every key: a SCAN from one of them has an entry
			}
			for _, e := range r.Entries {
				if _, ok := pool[string(e.Value)]; !ok || e.Version < 1 {
					return false
				}
			}
		}
		return true
	}
	record := func(p *pending, status string, done int64) {
		if progress != nil {
			progress.complete(p, status)
		}
		outstanding.Add(-1) // each request is recorded exactly once, by whoever ends it
		mu.Lock()
		defer mu.Unlock()
		if sum.verify != nil && p.sent != 0 {
			sum.verify.end(p.key, keyObservation{sent: p.sent, done: done, version: p.version,
				slot: p.slot, put: p.req.Op == "PUT", measured: p.measure}, status, s.Definite[status])
		}
		if !p.measure {
			if p.req.Op == "PUT" {
				sum.WarmupPuts++
				if status == "OK" {
					sum.WarmupPutOK++
				}
			}
			return
		}
		measured.Add(1)
		if p.waited {
			slotWaits.Add(1)
		}
		cl := sum.Classes[classNames[p.class]]
		cl.Count++
		if status == "" {
			cl.Timeouts++
			cl.Exceed++
			return
		}
		if status == "OK" || status == "NOT_FOUND" {
			good.Add(1)
		}
		lat := done - p.sched
		cl.corrH.RecordValue(max64(lat/1000, 1))
		cl.uncH.RecordValue(max64((done-p.sent)/1000, 1))
		lagH.RecordValue(max64((p.sent-p.sched)/1000, 1))
		sum.answer(classNames[p.class], status, lat, p.req.Key, p.version)
	}

	chooser := wl.Chooser()
	start := now() + int64(50*time.Millisecond)
	windowStart = start + int64(*warmup*1e9)
	end := windowStart + int64(*window*1e9)
	if err := sum.publishWindow(windowStart, end, *windowClock); err != nil {
		return err
	}
	if *progressPath != "" {
		progress, err = startProgress(*progressPath)
		if err != nil {
			return err
		}
	}
	for _, c := range cs {
		c.verify = sum.verify
		c.progress = progress
		wg.Add(2)
		go func(c *conn) { defer wg.Done(); c.writer(func(p *pending) { record(p, "", 0) }) }(c)
		go func(c *conn) { defer wg.Done(); c.reader(record, validate) }(c)
	}
	t := start
	i := 0
	for {
		gap := rng.ExpFloat64() / *rate
		if wl.Arrival == "constant" {
			gap = 1 / *rate
		}
		t += int64(gap * 1e9)
		if t >= end {
			break
		}
		// Sleep only for long gaps (Go timers can overshoot by up to ~1 ms);
		// spin for the rest so requests leave on time.
		if d := t - now(); d > 2_000_000 {
			time.Sleep(time.Duration(d - 1_000_000))
		}
		for t > now() {
			runtime.Gosched()
		}
		name := mix.Next(rng)
		k := chooser.Next(rng)
		p := &pending{class: indexOf(classNames, name), sched: t, key: k, measure: t >= windowStart}
		p.slot = rng.IntN(len(values))
		p.req = makeReq(name, keys[k], values[p.slot], wl.ScanLimit)
		if progress != nil {
			progress.schedule(p.req.Op)
		}
		outstanding.Add(1)
		// Never block the schedule: a request that cannot even be queued (the server
		// has stopped taking requests) fails like one that is never answered.
		select {
		case cs[i%len(cs)].queue <- p:
		default:
			record(p, "", 0)
		}
		sent.Add(1)
		i++
	}
	for _, c := range cs {
		close(c.queue)
	}
	// Wait for outstanding responses, then time out the rest. The queue and the in-flight
	// maps cannot tell when that is: a request the writer has taken off the queue and not
	// yet put in flight (or that waits for a slot) is in neither. Closing the connections
	// then would lose its answer or record a false timeout.
	deadline := time.Now().Add(*timeout)
	for time.Now().Before(deadline) {
		if outstanding.Load() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, c := range cs {
		c.mu.Lock()
		c.closing.Store(true)
		for rid, p := range c.inflight {
			delete(c.inflight, rid)
			record(p, "", 0)
		}
		c.mu.Unlock()
		c.nc.Close()
	}
	wg.Wait()
	if progress != nil {
		if err := progress.finish(); err != nil {
			return err
		}
	}
	for _, c := range cs {
		if c.broken.Load() {
			sum.BrokenConns++
		}
	}
	if outstanding.Load() != 0 {
		sum.LoaderOK = false
		sum.LoaderProblem = append(sum.LoaderProblem, "request accounting mismatch")
	}

	sum.Sent = sent.Load()
	sum.Measured = measured.Load()
	sum.AchievedRate = float64(sum.Measured) / *window
	sum.GoodRate = float64(good.Load()) / *window
	sum.SendLagUs = pct(lagH)
	sum.MixObserved = map[string]float64{}
	for n, cl := range sum.Classes {
		sum.finishClass(n, cl)
		if sum.Measured > 0 {
			sum.MixObserved[n] = float64(cl.Count) / float64(sum.Measured)
		}
	}
	// Load-generator self-check (spec §11.3 step 2). Send lag is the generator's only while requests find
	// a free in-flight slot: when 1% or more of the measured requests had to wait for one, the server is
	// behind, and that delay is part of the latency under test (counted from the scheduled time).
	sum.SlotWaits = slotWaits.Load()
	if sum.SendLagUs["p99"] > 2000 && float64(sum.SlotWaits) < 0.01*float64(sum.Measured) {
		sum.LoaderOK = false
		sum.LoaderProblem = append(sum.LoaderProblem, fmt.Sprintf("send lag p99 %d us > 2000 us", sum.SendLagUs["p99"]))
	}
	for n, want := range normalizedMix(wl.Mix) {
		if got := sum.MixObserved[n]; math.Abs(got-want) > 0.01 && sum.Measured > 10000 {
			sum.LoaderOK = false
			sum.LoaderProblem = append(sum.LoaderProblem, fmt.Sprintf("mix %s %.4f deviates from %.4f", n, got, want))
		}
	}
	if sum.verify != nil {
		sum.verify.finish(sum, keys, values)
	}
	return writeJSON(*out, sum)
}

func indexOf(names []string, n string) int {
	for i, x := range names {
		if x == n {
			return i
		}
	}
	return 0
}

func normalizedMix(m map[string]float64) map[string]float64 {
	t := 0.0
	for _, v := range m {
		t += v
	}
	out := map[string]float64{}
	for k, v := range m {
		out[k] = v / t
	}
	return out
}

func newClassStats() *classStats {
	return &classStats{Statuses: map[string]int64{}, corrH: hdr.New(1, 120_000_000, 3), uncH: hdr.New(1, 120_000_000, 3)}
}

func pct(h *hdr.Histogram) map[string]int64 {
	return map[string]int64{"p50": h.ValueAtQuantile(50), "p90": h.ValueAtQuantile(90), "p99": h.ValueAtQuantile(99),
		"p995": h.ValueAtQuantile(99.5), "p998": h.ValueAtQuantile(99.8), "p999": h.ValueAtQuantile(99.9),
		"max": h.Max(), "count": h.TotalCount()}
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func makeValues(rng *rand.Rand, size, n int) [][]byte {
	vs := make([][]byte, n)
	for i := range vs {
		v := make([]byte, size)
		for j := 0; j+8 <= size; j += 8 {
			binary.LittleEndian.PutUint64(v[j:], rng.Uint64())
		}
		for j := size &^ 7; j < size; j++ {
			v[j] = byte(rng.Uint32())
		}
		vs[i] = v
	}
	return vs
}

func makeReq(op string, key, value []byte, scanLimit uint32) kvp.Request {
	switch op {
	case "PUT":
		return kvp.Request{Op: "PUT", Key: key, Value: value}
	case "DELETE":
		return kvp.Request{Op: "DELETE", Key: key}
	case "SCAN":
		if scanLimit == 0 {
			scanLimit = 100
		}
		return kvp.Request{Op: "SCAN", Start: key, Limit: scanLimit}
	default:
		return kvp.Request{Op: "GET", Key: key}
	}
}

// writerHook is nil outside tests. The writer calls it for a request it has taken off the
// queue and has a slot for, before it puts the request in flight: the request is in neither then.
var writerHook func(p *pending)

func (c *conn) writer(fail func(*pending)) {
	var buf []byte
	var batch []*pending
	flush := func() {
		if err := c.bw.Flush(); err != nil {
			c.broken.Store(true)
		} else if len(batch) != 0 {
			c.progress.flushed(batch)
		}
		batch = batch[:0]
	}
	for p := range c.queue {
		select {
		case c.sem <- struct{}{}:
		default:
			// Blocked on the in-flight cap: the requests written so far must reach the server first,
			// or no response can ever free a slot (they would sit in the buffer until the queue is empty).
			flush()
			p.waited = true // the server holds max_in_flight requests: this delay is its doing
			select {
			case c.sem <- struct{}{}:
			case <-c.dead: // the connection is gone; the request fails unsent
				fail(p)
				continue
			}
		}
		if writerHook != nil {
			writerHook(p)
		}
		c.mu.Lock()
		if c.closing.Load() {
			c.mu.Unlock()
			<-c.sem
			fail(p)
			continue
		}
		rid := c.nextRID
		c.nextRID++
		if c.verify != nil {
			c.verify.begin(p.key)
		}
		p.sent = now()
		c.inflight[rid] = p
		c.mu.Unlock()
		buf = c.s.Append(buf[:0], rid, &p.req)
		if _, err := c.bw.Write(buf); err != nil {
			c.broken.Store(true)
		} else if c.progress != nil {
			batch = append(batch, p)
		}
		if len(c.queue) == 0 {
			flush()
		}
	}
	flush()
}

func (c *conn) reader(record func(*pending, string, int64), validate func(*pending, *kvp.Response) bool) {
	defer close(c.dead)
	var buf []byte
	for {
		r, b, err := c.s.ReadResponse(c.br, buf)
		buf = b
		if err != nil {
			if !c.closing.Load() {
				c.broken.Store(true)
			}
			return
		}
		done := now()
		c.mu.Lock()
		p := c.inflight[r.RID]
		delete(c.inflight, r.RID)
		c.mu.Unlock()
		if p == nil {
			if !c.closing.Load() {
				c.broken.Store(true)
			}
			return
		}
		<-c.sem
		p.version = r.Version
		status := r.Status
		if r.Op != p.req.Op || !validate(p, r) {
			status = "WRONG_RESPONSE"
		}
		record(p, status, done)
	}
}

// loadPhase writes every key once, closed loop with a pipeline depth of 32
// per connection.
func loadPhase(s *kvp.Schema, cs []*conn, keys, values [][]byte, versions []uint64) error {
	var next atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, len(cs))
	for ci, c := range cs {
		wg.Add(1)
		go func(ci int, c *conn) {
			defer wg.Done()
			const depth = 32
			var buf, rbuf []byte
			pendingKeys := map[uint64]bool{}
			var again []int // keys whose PUT was shed or left open: resent before any new key
			tries := map[int]int{}
			uncertain := map[int]uint64{}
			for {
				for len(pendingKeys) < depth {
					var k int
					if len(again) > 0 {
						k, again = again[0], again[1:]
					} else if k = int(next.Add(1) - 1); k >= len(keys) {
						break
					}
					buf = s.Append(buf[:0], uint64(k)+1, &kvp.Request{Op: "PUT", Key: keys[k], Value: values[k%len(values)]})
					c.bw.Write(buf)
					pendingKeys[uint64(k)+1] = true
				}
				if len(pendingKeys) == 0 {
					return
				}
				if err := c.bw.Flush(); err != nil {
					errs <- err
					return
				}
				r, b, err := s.ReadResponse(c.br, rbuf)
				rbuf = b
				if err != nil {
					errs <- err
					return
				}
				if !pendingKeys[r.RID] || r.Op != "PUT" || (r.Status == "OK" && r.Version < 1) {
					errs <- fmt.Errorf("invalid load phase PUT response")
					return
				}
				delete(pendingKeys, r.RID)
				k := int(r.RID) - 1
				if r.Status == "OK" && versions != nil {
					// Overload retries cannot advance the version. An indefinite
					// retry might still apply later, leaving the key ambiguous.
					if r.Version > 1+uncertain[k] {
						errs <- fmt.Errorf("load phase PUT version %d inconsistent with retries", r.Version)
						return
					}
					if r.Version == 1+uncertain[k] {
						versions[k] = r.Version
					}
				}
				if r.Status != "OK" {
					// OVERLOADED is definite and retriable. After UNAVAILABLE or INTERNAL the PUT may have
					// taken effect; sending the same PUT of the same value again does no harm here.
					if (r.Status == "OVERLOADED" || r.Status == "UNAVAILABLE" || r.Status == "INTERNAL") && tries[k] < 100 {
						tries[k]++
						if !s.Definite[r.Status] {
							uncertain[k]++
						}
						again = append(again, k)
						time.Sleep(time.Duration(20+rand.IntN(80)) * time.Millisecond)
					} else {
						errs <- fmt.Errorf("load phase PUT answered %s", r.Status)
						return
					}
				}
			}
		}(ci, c)
	}
	wg.Wait()
	close(errs)
	return <-errs
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if path == "" {
		_, err = os.Stdout.Write(b)
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// ---------------------------------------------------------------- history

type hevent struct {
	Index   int64          `json:"index"`
	Time    int64          `json:"time"`
	Process int64          `json:"process"`
	Type    string         `json:"type"`
	F       string         `json:"f"`
	Key     string         `json:"key"`
	Value   map[string]any `json:"value,omitempty"`
	Error   string         `json:"error,omitempty"`
}

type histWriter struct {
	mu  sync.Mutex
	w   *bufio.Writer
	idx int64
}

func (h *histWriter) emit(e hevent) {
	h.mu.Lock()
	e.Index = h.idx
	h.idx++
	if e.Time == 0 {
		e.Time = now()
	}
	b, _ := json.Marshal(e)
	h.w.Write(b)
	h.w.WriteByte('\n')
	h.mu.Unlock()
}

type histOp struct {
	f        string
	key      int
	process  int64
	val      uint64
	cond     bool
	expected uint64
	call     int64
}

func cmdHistory(args []string) error {
	fs := flag.NewFlagSet("history", flag.ExitOnError)
	kvpPath := fs.String("kvp", "", "kvp.json of the variant")
	epPath := fs.String("endpoints", "", "endpoints file")
	nkeys := fs.Int("keys", 100, "number of keys")
	nconns := fs.Int("connections", 16, "connections")
	depth := fs.Int("depth", 4, "requests in flight per connection (each slot is one logical process)")
	dur := fs.Duration("duration", 30*time.Second, "how long to run")
	seed := fs.Uint64("seed", 1, "seed")
	mixFlag := fs.String("mix", "get=0.4,put=0.3,cas=0.15,del=0.1,cdel=0.05", "operation mix")
	valBytes := fs.Int("value-bytes", 64, "value size (>= 8; the first 8 bytes carry a unique id)")
	keyPrefix := fs.String("key-prefix", "h", "key prefix")
	zipf := fs.Float64("zipf", 0.9, "zipfian exponent over keys (0 = uniform)")
	outPath := fs.String("out", "history.jsonl", "output JSONL")
	opTimeout := fs.Duration("op-timeout", 5*time.Second, "after this long an operation is recorded as :info")
	rate := fs.Float64("rate", 0, "total operations per second across all connections (0 = as fast as possible)")
	finalRead := fs.Bool("final-read", false, "after the run, read every key once (recorded in the same history)")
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
	nextProc.Store(0)
	stats := struct {
		sync.Mutex
		byType map[string]int64
	}{byType: map[string]int64{}}
	stop := now() + int64(*dur)
	var wg sync.WaitGroup
	for ci := 0; ci < *nconns; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(*seed, uint64(ci)+1))
			hc := &histConn{s: s, addr: addrs[ci%len(addrs)], depth: *depth, rng: rng, hw: hw,
				keys: keys, chooser: chooser, names: names, cum: cum, valBytes: *valBytes,
				nextVal: &nextVal, nextProc: &nextProc, stop: stop, opTimeout: *opTimeout}
			if *rate > 0 {
				hc.connRate = *rate / float64(*nconns)
			}
			counts := hc.run()
			stats.Lock()
			for k, v := range counts {
				stats.byType[k] += v
			}
			stats.Unlock()
		}(ci)
	}
	wg.Wait()
	if *finalRead {
		final := finalReads(s, addrs[0], keys, hw, &nextProc, 60*time.Second, *valBytes)
		stats.byType["final_reads"] = final
	}
	hw.mu.Lock()
	hw.w.Flush()
	hw.mu.Unlock()
	return writeJSON("", map[string]any{"history": *outPath, "events": hw.idx, "counts": stats.byType})
}

// finalReads GETs every key once, retrying connection failures for up to
// patience (the server may still be recovering), and records the reads.
func finalReads(s *kvp.Schema, addr string, keys []string, hw *histWriter, nextProc *atomic.Uint64, patience time.Duration, valBytes int) int64 {
	deadline := time.Now().Add(patience)
	var done int64
	i := 0
	for i < len(keys) && time.Now().Before(deadline) {
		c, err := dial(s, addr, 1)
		if err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		for i < len(keys) {
			proc := int64(nextProc.Add(1))
			hw.emit(hevent{Process: proc, Type: "invoke", F: "get", Key: keys[i], Value: map[string]any{}})
			buf := s.Append(nil, uint64(i)+1, &kvp.Request{Op: "GET", Key: []byte(keys[i])})
			c.nc.SetDeadline(time.Now().Add(10 * time.Second))
			if _, err := c.nc.Write(buf); err != nil {
				hw.emit(hevent{Process: proc, Type: "info", F: "get", Key: keys[i], Error: "connection lost"})
				break
			}
			r, _, err := s.ReadResponse(c.br, nil)
			if err != nil {
				hw.emit(hevent{Process: proc, Type: "info", F: "get", Key: keys[i], Error: "connection lost"})
				break
			}
			ev := hevent{Process: proc, F: "get", Key: keys[i], Value: map[string]any{}}
			switch r.Status {
			case "OK":
				ev.Type = "ok"
				ev.Value["status"] = "OK"
				ev.Value["version"] = r.Version
				ev.Value["v"] = valueID(r.Value, valBytes)
			case "NOT_FOUND":
				ev.Type = "ok"
				ev.Value["status"] = "NOT_FOUND"
			default:
				ev.Type = "fail"
				ev.Error = r.Status
			}
			hw.emit(ev)
			done++
			i++
		}
		c.nc.Close()
	}
	return done
}

func parseMix(s string) ([]string, []float64) {
	var names []string
	var cum []float64
	t := 0.0
	parts := strings.Split(s, ",")
	sort.Strings(parts)
	for _, p := range parts {
		kv := strings.SplitN(p, "=", 2)
		var v float64
		fmt.Sscanf(kv[1], "%g", &v)
		t += v
		names = append(names, kv[0])
		cum = append(cum, t)
	}
	for i := range cum {
		cum[i] /= t
	}
	return names, cum
}

type histConn struct {
	s         *kvp.Schema
	addr      string
	depth     int
	rng       *rand.Rand
	hw        *histWriter
	keys      []string
	chooser   workload.KeyChooser
	names     []string
	cum       []float64
	valBytes  int
	nextVal   *atomic.Uint64
	nextProc  *atomic.Uint64
	stop      int64
	opTimeout time.Duration
	lastVer   map[int]uint64
	connRate  float64 // ops/s on this connection, 0 = unlimited
	nextAt    int64
}

// pace waits for this connection's next Poisson arrival when a rate is set.
func (h *histConn) pace() {
	if h.connRate <= 0 {
		return
	}
	if h.nextAt == 0 {
		h.nextAt = now()
	}
	h.nextAt += int64(h.rng.ExpFloat64() / h.connRate * 1e9)
	if d := h.nextAt - now(); d > 0 {
		time.Sleep(time.Duration(d))
	}
}

type completion struct {
	rid  uint64
	resp *kvp.Response
	err  error
	at   int64
}

// run keeps depth operations in flight on one connection until stop; it
// reconnects (with new process ids) after a connection breaks.
func (h *histConn) run() map[string]int64 {
	counts := map[string]int64{}
	h.lastVer = map[int]uint64{}
	for now() < h.stop {
		c, err := dial(h.s, h.addr, h.depth)
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		h.session(c, counts)
		c.nc.Close()
	}
	return counts
}

func (h *histConn) session(c *conn, counts map[string]int64) {
	comp := make(chan completion, h.depth*2)
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			// A fresh buffer per response: the main loop reads Value later.
			r, _, err := h.s.ReadResponse(c.br, nil)
			cp := completion{at: now(), err: err}
			if err == nil {
				cp.rid, cp.resp = r.RID, r
			}
			select {
			case comp <- cp:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	inflight := map[uint64]*histOp{}
	procs := make([]int64, h.depth)
	for i := range procs {
		procs[i] = int64(h.nextProc.Add(1))
	}
	free := append([]int64(nil), procs...)
	var rid uint64
	var buf []byte
	send := func(proc int64) bool {
		h.pace()
		op := h.newOp(proc)
		rid++
		inflight[rid] = op
		req := kvp.Request{Key: []byte(h.keys[op.key])}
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
		op.call = now()
		h.hw.emit(hevent{Time: op.call, Process: proc, Type: "invoke", F: op.f, Key: h.keys[op.key], Value: val})
		buf = h.s.Append(buf[:0], rid, &req)
		if _, err := c.nc.Write(buf); err != nil {
			return false
		}
		return true
	}
	for len(free) > 0 && now() < h.stop {
		p := free[len(free)-1]
		free = free[:len(free)-1]
		if !send(p) {
			break
		}
	}
	timer := time.NewTimer(h.opTimeout)
	defer timer.Stop()
	for len(inflight) > 0 {
		timer.Reset(h.opTimeout)
		select {
		case cp := <-comp:
			if cp.err != nil {
				h.infoAll(inflight, "connection lost", counts)
				return
			}
			op := inflight[cp.rid]
			if op == nil {
				continue
			}
			delete(inflight, cp.rid)
			h.complete(op, cp.resp, cp.at, counts)
			if now() < h.stop && !send(op.process) {
				h.infoAll(inflight, "connection lost", counts)
				return
			}
		case <-timer.C:
			h.infoAll(inflight, "TIMEOUT", counts)
			return
		}
	}
}

func (h *histConn) infoAll(inflight map[uint64]*histOp, why string, counts map[string]int64) {
	for rid, op := range inflight {
		h.hw.emit(hevent{Process: op.process, Type: "info", F: op.f, Key: h.keys[op.key], Error: why})
		counts["info"]++
		delete(inflight, rid)
	}
}

func (h *histConn) newOp(proc int64) *histOp {
	var k int
	if h.chooser != nil {
		k = h.chooser.Next(h.rng)
	} else {
		k = h.rng.IntN(len(h.keys))
	}
	u := h.rng.Float64()
	f := h.names[len(h.names)-1]
	for i, c := range h.cum {
		if u < c {
			f = h.names[i]
			break
		}
	}
	op := &histOp{key: k, process: proc}
	switch f {
	case "get":
		op.f = "get"
	case "put":
		op.f = "put"
		op.val = h.nextVal.Add(1)
	case "cas":
		op.f = "put"
		op.val = h.nextVal.Add(1)
		op.cond = true
		op.expected = h.guess(k)
	case "del":
		op.f = "del"
	case "cdel":
		op.f = "del"
		op.cond = true
		op.expected = h.guess(k)
	}
	return op
}

// guess picks an expected version: usually the last one seen, sometimes 0 or a stale one.
func (h *histConn) guess(k int) uint64 {
	v := h.lastVer[k]
	switch r := h.rng.IntN(10); {
	case r == 0:
		return 0
	case r == 1 && v > 1:
		return v - 1
	}
	return v
}

// corruptID is recorded as the value id of a read whose bytes are not what any write of the history
// stores. No write has this id (ids count up from 1), so idcheck reports the read.
const corruptID = uint64(1) << 62

// valueID returns the id of a value written by histConn.value, or corruptID if v has another length
// or other bytes. valBytes <= 0 skips the length check.
func valueID(v []byte, valBytes int) uint64 {
	if len(v) < 8 || (valBytes > 0 && len(v) != valBytes) {
		return corruptID
	}
	id := binary.BigEndian.Uint64(v)
	for i := 8; i < len(v); i++ {
		if v[i] != byte(id>>(8*(i%8))) {
			return corruptID
		}
	}
	return id
}

func (h *histConn) value(id uint64) []byte {
	v := make([]byte, h.valBytes)
	binary.BigEndian.PutUint64(v, id)
	for i := 8; i < len(v); i++ {
		v[i] = byte(id >> (8 * (i % 8)))
	}
	return v
}

func (h *histConn) complete(op *histOp, r *kvp.Response, at int64, counts map[string]int64) {
	ev := hevent{Time: at, Process: op.process, F: op.f, Key: h.keys[op.key], Value: map[string]any{}}
	switch r.Status {
	case "OK":
		ev.Type = "ok"
		ev.Value["status"] = "OK"
		switch op.f {
		case "get":
			ev.Value["version"] = r.Version
			ev.Value["v"] = valueID(r.Value, h.valBytes)
		default:
			ev.Value["version"] = r.Version
		}
		h.lastVer[op.key] = r.Version
	case "NOT_FOUND", "VERSION_MISMATCH":
		// Definite outcomes that constrain the state: checked like OK.
		ev.Type = "ok"
		ev.Value["status"] = r.Status
		if r.Status == "NOT_FOUND" {
			h.lastVer[op.key] = 0
		}
	case "NO_SPACE", "OVERLOADED":
		// Definite: the operation did not take effect.
		ev.Type = "fail"
		ev.Error = r.Status
	case "UNAVAILABLE":
		// Indefinite: it may have taken effect (for example during recovery).
		ev.Type = "info"
		ev.Error = r.Status
	default:
		// Anything else is unexpected; INTERNAL is indefinite, so record it as such.
		ev.Type = "info"
		ev.Error = r.Status
		counts["unexpected:"+r.Status]++
	}
	counts[ev.Type]++
	h.hw.emit(ev)
}

// runClosed keeps max_in_flight_per_connection requests outstanding on every
// connection and reports throughput and latency (send to completion) for the
// measurement window.
func runClosed(s *kvp.Schema, cs []*conn, wl *workload.Def, keys, values [][]byte, rng *rand.Rand,
	sum *runSummary, warmup, window float64, out string, opTimeout time.Duration, windowClock string) error {
	mix := wl.NewMix()
	names := mix.Names()
	for _, n := range names {
		sum.Classes[n] = newClassStats()
		sum.Classes[n].samples.dir = filepath.Dir(out)
	}
	chooser := wl.Chooser()
	start := now()
	wStart := start + int64(warmup*1e9)
	wEnd := wStart + int64(window*1e9)
	if err := sum.publishWindow(wStart, wEnd, windowClock); err != nil {
		return err
	}
	var mu sync.Mutex
	var measured, good atomic.Int64
	var wg sync.WaitGroup
	for ci, c := range cs {
		wg.Add(1)
		seed := rng.Uint64()
		go func(ci int, c *conn) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(ci)))
			type inflight struct {
				class int
				sent  int64
				key   int
				slot  int
			}
			out := map[uint64]inflight{}
			// Any early exit (write error, read error, invalid RID) must
			// account for every outstanding request sent in the window.
			defer func() {
				if len(out) == 0 {
					return
				}
				c.broken.Store(true)
				mu.Lock()
				defer mu.Unlock()
				for _, f := range out {
					if sum.verify != nil {
						sum.verify.end(f.key, keyObservation{put: true}, "", false)
					}
					if f.sent >= wStart && f.sent < wEnd {
						measured.Add(1)
						cl := sum.Classes[names[f.class]]
						cl.Count++
						cl.Timeouts++
						cl.Exceed++
					}
				}
			}()
			c.nc.SetWriteDeadline(time.Now().Add(time.Duration(wEnd-now()) + opTimeout))
			var rid uint64
			var buf, rbuf []byte
			send := func() bool {
				name := mix.Next(r)
				k := chooser.Next(r)
				slot := r.IntN(len(values))
				req := makeReq(name, keys[k], values[slot], wl.ScanLimit)
				rid++
				buf = s.Append(buf[:0], rid, &req)
				if sum.verify != nil {
					sum.verify.begin(k)
				}
				out[rid] = inflight{class: indexOf(names, name), key: k, slot: slot, sent: now()}
				_, err := c.nc.Write(buf)
				return err == nil
			}
			for i := 0; i < wl.MaxInFlightPerConnection; i++ {
				if !send() {
					return
				}
			}
			for len(out) > 0 {
				c.nc.SetReadDeadline(time.Now().Add(opTimeout)) // a silent server must not hang the run
				resp, b, err := s.ReadResponse(c.br, rbuf)
				rbuf = b
				if err != nil {
					return
				}
				t := now()
				f, ok := out[resp.RID]
				if !ok {
					return
				}
				if resp.Op != names[f.class] || (resp.Op == "PUT" && resp.Status == "OK" && resp.Version < 1) {
					resp.Status = "WRONG_RESPONSE"
				}
				delete(out, resp.RID)
				inWindow := f.sent >= wStart && f.sent < wEnd
				mu.Lock()
				if sum.verify != nil {
					sum.verify.end(f.key, keyObservation{sent: f.sent, done: t, version: resp.Version,
						slot: f.slot, put: true, measured: inWindow}, resp.Status, s.Definite[resp.Status])
				}
				if inWindow { // sent in the window, answered in it or after it
					measured.Add(1)
					cl := sum.Classes[names[f.class]]
					cl.Count++
					if resp.Status == "OK" || resp.Status == "NOT_FOUND" {
						good.Add(1)
					}
					lat := t - f.sent
					cl.corrH.RecordValue(max64(lat/1000, 1))
					cl.uncH.RecordValue(max64(lat/1000, 1))
					sum.answer(names[f.class], resp.Status, lat, keys[f.key], resp.Version)
				}
				mu.Unlock()
				if t < wEnd {
					if !send() {
						return
					}
				}
			}
		}(ci, c)
	}
	wg.Wait()
	for _, c := range cs {
		c.nc.Close()
		if c.broken.Load() {
			sum.BrokenConns++
		}
	}
	sum.Measured = measured.Load()
	sum.AchievedRate = float64(sum.Measured) / window
	sum.GoodRate = float64(good.Load()) / window
	sum.SendLagUs = map[string]int64{}
	sum.MixObserved = map[string]float64{}
	for n, cl := range sum.Classes {
		sum.finishClass(n, cl)
		if sum.Measured > 0 {
			sum.MixObserved[n] = float64(cl.Count) / float64(sum.Measured)
		}
	}
	if sum.verify != nil {
		sum.verify.finish(sum, keys, values)
	}
	return writeJSON(out, sum)
}
