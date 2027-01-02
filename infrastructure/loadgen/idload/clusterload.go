package main

// idload cluster-load: an open-loop load of a named workload against a replicated F1 service
// (F1-D4 and deeper), with sessions, redirects and a per-request ledger.
//
// Where cluster-history records a history to be checked, cluster-load answers a different question:
// how long did each scheduled request wait for its answer? Requests are scheduled by one global
// arrival process (the workload's, at --rate) and dealt round-robin to the workload's connections.
// A client is one goroutine with one connection, one random session ClientId and at most one request
// on the wire. A request that arrives while its client is busy waits in the client's queue (as deep
// as the workload's max_in_flight_per_connection), and the wait counts as latency, because latency
// is measured from the scheduled time, as in `run` (coordinated omission). A request that finds its
// queue full is not sent at all: it is a ledger row with sent=false. A request whose deadline has
// passed before its client reaches it is not sent either.
//
// A client follows the retry rule of the card (kvp.md Section 5). NOT_LEADER is definite: the request
// is resent to LeaderHint, or to the next node when the hint is empty. A transport error, an attempt
// timeout, TIMEOUT or UNAVAILABLE leave the outcome open, so the request is resent, to the next node,
// as the same session write (same ClientId and Seq, same bytes) until a definite answer arrives or the
// request's deadline (--op-deadline after its scheduled time) passes. OVERLOADED is retried on the same
// node. GET carries no session. The pause before a resend is set by --pace (see paces). A request that
// has been sent on three times without any pause waits --hop-pause before each further resend, so that
// a service without a leader is not met by a storm of connections from every client at once.
//
// Output, all on this process's clock (the summary's base_monotonic_ns converts it to CLOCK_MONOTONIC):
//   - --ledger: one JSON line per scheduled request, written once the request has ended:
//     {"i","op","key","sched","disp","call","end","status","redirects","attempts","sent","node"}.
//     i is the request's number in the schedule, key the key index (the key is the workload's key
//     format of it, after --key-prefix), sched the scheduled time, disp the time the dispatcher
//     handed it to its client, call the time the client started it (0 if never sent), end the time of
//     the final answer or the give-up, status the final status name (null without a definite answer),
//     redirects the number of NOT_LEADER answers to this one request, attempts the number of sends.
//   - --history: the Jepsen-style history of the sent requests (kv-session model of idcheck): invoke
//     at the first send, one completion at the definite answer (ok for OK, NOT_FOUND and
//     VERSION_MISMATCH; fail for every other status the status table of kvp.json calls definite; info
//     for the rest and for no answer). A PUT carries its value fingerprint v, client_id and seq.
//     A successful GET carries the same fingerprint of its entire returned value.
//   - stdout: the summary (JSON) once the files are complete.
//
// The ledger and the history are written by goroutines of their own, from queues that never block a
// client: a stalled disk delays the files, not the load.
//
// Self-check: the dispatch lag of a request is the time from its scheduled time to the moment the
// dispatcher hands it over to its client; queueing behind an earlier request of the same client is not
// dispatch lag, it is latency. Like `run`, the load is not trusted when the p99 of the dispatch lag
// exceeds 2000 us (loader_ok=false, with loader_problems); here the p99 is taken over the whole run,
// warm-up included. The p99 does not see a stall of the whole process that is short against the run
// (a second in a run of minutes delays well under 1% of the dispatches), so the longest dispatch lag
// is reported too, and every ledger row carries its own dispatch time (disp): a caller that judges
// requests by their latency can tell the delay the generator caused from the delay of the service.
// The summary also counts protocol errors (a failed HELLO, a response with the wrong RequestId,
// trailing bytes, a malformed body) and LeaderHints that are not endpoints, and keeps the first few of
// each, so that the caller can fail a run that shows them.
//
// Stop: --max-duration after the schedule starts, SIGTERM or SIGINT, and with --stdin-stop EOF on
// stdin (the parent closes the pipe, or dies). Scheduling stops; every request already scheduled is
// still run to its own deadline; the files are completed and flushed; the summary says what stopped
// the run (stopped_by); the exit status is 0.

import (
	"bufio"
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"infracraftbench/tools/internal/kvp"
	"infracraftbench/tools/internal/workload"
)

// loaderLagLimitNs is the self-check limit of the dispatch lag p99, the same as the one of `run`.
const loaderLagLimitNs = 2_000_000

// maxRate is far above anything a workload asks for. A rate that is infinite, or a typo that comes close, would
// turn the dispatcher into a loop that never waits and fills memory with its records.
const maxRate = 1_000_000

// clusterDispatchHook is nil outside tests. The dispatcher calls it for request i after the request's
// scheduled time has come and before it takes the dispatch time: a test delays the dispatcher with it.
var clusterDispatchHook func(i int64)

// clusterJobHook is nil outside tests. A client calls it for a request it has decided to run (its
// deadline had not passed), before the first send: a test lets the deadline pass in that moment.
var clusterJobHook func(j int64)

type clusterLoadConfig struct {
	KVP, Endpoints, Workload string
	Rate                     float64
	Seed                     uint64
	Clients                  int // 0: the workload's connection count
	KeyPrefix                string
	ValueIDBase              uint64
	OpDeadline, AttemptTO    time.Duration
	Pace                     string
	HopPause                 time.Duration // see freeResends; 0: no pause
	MaxDuration              time.Duration
	ReadyFile                string
	HistoryName, LedgerName  string // where the caller puts the files; reported in the summary only
}

// ---------------------------------------------------------------- waiting for the schedule

const (
	// spinNs is how long before a request's time the dispatcher stops sleeping and spins. Go's own timers
	// are good to about a millisecond, so it sleeps with the kernel's (clock_nanosleep on an absolute
	// time) and spins only for the last stretch. That costs a quarter of a core where spinning through
	// every gap costs most of one, and a thread that sleeps is scheduled promptly when it wakes: on a busy
	// machine a spinner that has used up its share waits for its turn behind its neighbours.
	spinNs = 250_000
	// sleepChunkNs bounds one sleep, so that a stop is noticed within this long.
	sleepChunkNs = 20_000_000
)

// waitUntil returns when this process's clock reaches t (nanoseconds, as now() counts them) or the
// run is stopped. baseMono is CLOCK_MONOTONIC at this process's time origin.
func waitUntil(st *stopper, baseMono, t int64) {
	for !st.stopped() {
		d := t - now()
		if d <= spinNs {
			break
		}
		wake := t - spinNs
		if d > sleepChunkNs+spinNs {
			wake = now() + sleepChunkNs
		}
		ts := unix.NsecToTimespec(baseMono + wake)
		if err := unix.ClockNanosleep(unix.CLOCK_MONOTONIC, unix.TIMER_ABSTIME, &ts, nil); err != nil && err != unix.EINTR {
			time.Sleep(50 * time.Microsecond) // no kernel sleep to be had: fall back, never spin the whole gap
		}
	}
	for t > now() && !st.stopped() {
		runtime.Gosched()
	}
}

// ---------------------------------------------------------------- stop

// stopper is the one place that ends a run. The first reason given is the one reported.
type stopper struct {
	once   sync.Once
	ch     chan struct{}
	mu     sync.Mutex
	reason string
}

func newStopper() *stopper { return &stopper{ch: make(chan struct{})} }

func (s *stopper) stop(reason string) {
	s.once.Do(func() {
		s.mu.Lock()
		s.reason = reason
		s.mu.Unlock()
		close(s.ch)
	})
}

func (s *stopper) stopped() bool {
	select {
	case <-s.ch:
		return true
	default:
		return false
	}
}

func (s *stopper) why() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reason
}

func (s *stopper) stopOnEOF(r io.Reader) {
	io.Copy(io.Discard, r)
	s.stop("stdin")
}

// ---------------------------------------------------------------- pace

// gapRange is a pause: min, plus a uniform draw below span.
type gapRange struct{ min, span time.Duration }

func (g gapRange) none() bool { return g.min <= 0 && g.span <= 0 }

const (
	// freeResends is how many times a request is resent without any pause before --hop-pause applies.
	// Resending at once is how a client finds a leader quickly, but with no leader (an election, a
	// partition) every client would go round the nodes as fast as its connections can be made, tens of
	// thousands of connections a second from a few dozen clients; the pause caps a client at one
	// connection per --hop-pause. A request that has been resent this often is no longer a normal one.
	freeResends = 3
	// defaultHopPause is --hop-pause's default: 50 connections a second from each client in the worst case.
	defaultHopPause = 20 * time.Millisecond
)

// pace is the pause before a client resends a request.
//
//	immediate: NOT_LEADER, TIMEOUT and UNAVAILABLE resend to another node at once; a transport error,
//	           an attempt timeout and OVERLOADED wait 10 ms.
//	polite:    the timing of cluster-history. Pauses of 20-100 ms (50-200 ms for OVERLOADED) after a
//	           transport error, after NOT_LEADER without a hint and after TIMEOUT or UNAVAILABLE, which
//	           stay on the same node.
type pace struct {
	errGap        gapRange // after a transport error, an attempt timeout or a protocol error (the client moves to the next node)
	overloadGap   gapRange // after OVERLOADED (the client stays)
	emptyHintGap  gapRange // after NOT_LEADER without a hint (the client moves to the next node)
	indefiniteGap gapRange // after TIMEOUT or UNAVAILABLE
	stayOnTimeout bool     // TIMEOUT and UNAVAILABLE: stay on the node (and pause), instead of moving on
}

var paces = map[string]pace{
	"immediate": {errGap: gapRange{min: 10 * time.Millisecond}, overloadGap: gapRange{min: 10 * time.Millisecond}},
	"polite": {errGap: gapRange{20 * time.Millisecond, 80 * time.Millisecond},
		overloadGap:   gapRange{50 * time.Millisecond, 150 * time.Millisecond},
		emptyHintGap:  gapRange{20 * time.Millisecond, 80 * time.Millisecond},
		indefiniteGap: gapRange{20 * time.Millisecond, 80 * time.Millisecond},
		stayOnTimeout: true},
}

// ---------------------------------------------------------------- sinks

// sink is an unbounded queue drained by a goroutine that encodes the items and writes them out.
// push never waits for the writer, however slow the file is: the load must not feel the disk.
type sink[T any] struct {
	mu     sync.Mutex
	cond   *sync.Cond
	q      []T
	closed bool
	peak   int
	n      int64 // items taken from the queue (written, or counted when there is no writer)
	err    error // the first write error; read only after wait
	wg     sync.WaitGroup
}

func newSink[T any](w io.Writer, enc func([]byte, T) []byte) *sink[T] {
	s := &sink[T]{}
	s.cond = sync.NewCond(&s.mu)
	s.wg.Add(1)
	go s.run(w, enc)
	return s
}

func (s *sink[T]) push(v T) {
	s.mu.Lock()
	s.q = append(s.q, v)
	if len(s.q) > s.peak {
		s.peak = len(s.q)
	}
	s.mu.Unlock()
	s.cond.Signal()
}

func (s *sink[T]) run(w io.Writer, enc func([]byte, T) []byte) {
	defer s.wg.Done()
	var bw *bufio.Writer
	if w != nil {
		bw = bufio.NewWriterSize(w, 1<<20)
	}
	var buf []byte
	var batch []T
	lastFlush := time.Now()
	for {
		s.mu.Lock()
		for len(s.q) == 0 && !s.closed {
			s.cond.Wait()
		}
		batch, s.q = s.q, batch[:0]
		done := s.closed && len(batch) == 0
		s.mu.Unlock()
		if done {
			break
		}
		for _, v := range batch {
			s.n++
			if bw == nil || s.err != nil {
				continue
			}
			buf = enc(buf[:0], v)
			if _, err := bw.Write(buf); err != nil {
				s.err = err
			}
		}
		clear(batch)
		if bw != nil && s.err == nil && time.Since(lastFlush) > 200*time.Millisecond {
			if err := bw.Flush(); err != nil {
				s.err = err
			}
			lastFlush = time.Now()
		}
	}
	if bw != nil && s.err == nil {
		s.err = bw.Flush()
	}
}

// finish closes the queue, waits until everything is written and reports the first write error.
func (s *sink[T]) finish() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.cond.Broadcast()
	s.wg.Wait()
	return s.err
}

// ---------------------------------------------------------------- ledger

type ledgerRow struct {
	Idx                    int64
	Op                     string
	Key                    int
	Sched, Disp, Call, End int64
	Status                 string // "": no definite answer
	Redirects, Attempts    int
	Sent                   bool
	Node                   string
}

func appendLedgerRow(b []byte, r ledgerRow) []byte {
	b = append(b, `{"i":`...)
	b = strconv.AppendInt(b, r.Idx, 10)
	b = append(b, `,"op":"`...)
	b = append(b, r.Op...)
	b = append(b, `","key":`...)
	b = strconv.AppendInt(b, int64(r.Key), 10)
	b = append(b, `,"sched":`...)
	b = strconv.AppendInt(b, r.Sched, 10)
	b = append(b, `,"disp":`...)
	b = strconv.AppendInt(b, r.Disp, 10)
	b = append(b, `,"call":`...)
	b = strconv.AppendInt(b, r.Call, 10)
	b = append(b, `,"end":`...)
	b = strconv.AppendInt(b, r.End, 10)
	if r.Status == "" {
		b = append(b, `,"status":null`...)
	} else {
		b = append(b, `,"status":`...)
		b = strconv.AppendQuote(b, r.Status)
	}
	b = append(b, `,"redirects":`...)
	b = strconv.AppendInt(b, int64(r.Redirects), 10)
	b = append(b, `,"attempts":`...)
	b = strconv.AppendInt(b, int64(r.Attempts), 10)
	if r.Sent {
		b = append(b, `,"sent":true`...)
	} else {
		b = append(b, `,"sent":false`...)
	}
	b = append(b, `,"node":`...)
	b = strconv.AppendQuote(b, r.Node)
	return append(b, '}', '\n')
}

// ---------------------------------------------------------------- summary

type latencyUS struct {
	Count int64 `json:"count"`
	P50   int64 `json:"p50"`
	P90   int64 `json:"p90"`
	P99   int64 `json:"p99"`
	P999  int64 `json:"p999"`
	Max   int64 `json:"max"`
}

// nearestRank is the nearest-rank percentile (p in percent) of sorted, in the samples' unit.
func nearestRank(sorted []int64, p float64) int64 {
	i := int(math.Ceil(float64(len(sorted))*p/100)) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

// summarizeLag sorts the nanosecond samples and returns microseconds and the exact p99 in ns.
func summarizeLag(v []int64) (latencyUS, int64) {
	out := latencyUS{Count: int64(len(v))}
	if len(v) == 0 {
		return out, 0
	}
	slices.Sort(v)
	out.P50, out.P90, out.P99, out.P999, out.Max = nearestRank(v, 50)/1000, nearestRank(v, 90)/1000,
		nearestRank(v, 99)/1000, nearestRank(v, 99.9)/1000, v[len(v)-1]/1000
	return out, nearestRank(v, 99)
}

type clusterSummary struct {
	BaseMonotonicNS      int64            `json:"base_monotonic_ns"`
	SchedStartNS         int64            `json:"sched_start_ns"`
	Rate                 float64          `json:"rate"`
	Clients              int              `json:"clients"`
	Scheduled            int64            `json:"scheduled"`
	Dropped              int64            `json:"dropped"`     // the client's queue was full: never sent
	UnsentLate           int64            `json:"unsent_late"` // the deadline had passed before the client reached it: never sent
	DispatchLagUS        latencyUS        `json:"dispatch_lag_us"`
	IdlePickupLagUS      latencyUS        `json:"idle_pickup_lag_us"` // call - sched of the requests that found their client idle
	Counts               map[string]int64 `json:"counts"`             // ok, fail, info, dropped, unsent_late: they add up to scheduled
	Statuses             map[string]int64 `json:"statuses"`           // final status of the requests that got a definite answer
	BadHints             int64            `json:"bad_hints"`          // NOT_LEADER with a LeaderHint that is not an endpoint
	BadHintSamples       []string         `json:"bad_hint_samples"`   // the first few: the hint, and the node that sent it
	ProtocolErrors       int64            `json:"protocol_errors"`
	ProtocolErrorSamples []string         `json:"protocol_error_samples"`
	StoppedBy            string           `json:"stopped_by"`
	WriteErrors          []string         `json:"write_errors"` // the ledger or the history could not be written: the files are incomplete
	LedgerRows           int64            `json:"ledger_rows"`
	HistoryEvents        int64            `json:"history_events"`
	WriterBacklogPeak    map[string]int   `json:"writer_backlog_peak"`
	Pace                 string           `json:"pace"`
	Workload             string           `json:"workload"`
	History              string           `json:"history"`
	Ledger               string           `json:"ledger"`
	LoaderOK             bool             `json:"loader_ok"`
	LoaderProblems       []string         `json:"loader_problems"`
}

// ---------------------------------------------------------------- the command

func cmdClusterLoad(args []string) error {
	fs := flag.NewFlagSet("cluster-load", flag.ExitOnError)
	cfg := clusterLoadConfig{}
	fs.StringVar(&cfg.KVP, "kvp", "", "kvp.json of the variant")
	fs.StringVar(&cfg.Endpoints, "endpoints", "", "endpoints file (every node's kv address)")
	fs.StringVar(&cfg.Workload, "workload", "", "workload definition (WL-*.yaml); only GET and PUT")
	fs.Float64Var(&cfg.Rate, "rate", 0, "offered operations per second")
	fs.Uint64Var(&cfg.Seed, "seed", 1, "seed")
	fs.IntVar(&cfg.Clients, "clients", 0, "override the workload's connection count (one client each)")
	fs.StringVar(&cfg.KeyPrefix, "key-prefix", "", "prefix prepended to every key")
	fs.Uint64Var(&cfg.ValueIDBase, "value-id-base", 1_000_001, "first write id (the first 8 bytes of every PUT value)")
	fs.DurationVar(&cfg.OpDeadline, "op-deadline", 15*time.Second, "an operation gets this long from its scheduled time")
	fs.DurationVar(&cfg.AttemptTO, "attempt-timeout", time.Second, "per-attempt response timeout")
	fs.StringVar(&cfg.Pace, "pace", "immediate", "retry timing: immediate (resend at once) or polite (the pauses of cluster-history)")
	fs.DurationVar(&cfg.HopPause, "hop-pause", defaultHopPause, "wait this long before each resend that follows three resends without a pause (0: never)")
	fs.DurationVar(&cfg.MaxDuration, "max-duration", time.Hour, "safety net: stop scheduling this long after the schedule starts")
	histOut := fs.String("history", "", "Jepsen-style history (kv-session model) written here")
	ledgerOut := fs.String("ledger", "", "per-request ledger (JSONL) written here")
	fs.StringVar(&cfg.ReadyFile, "ready-file", "", "written (base_monotonic_ns, sched_start_ns) when the schedule starts")
	stdinStop := fs.Bool("stdin-stop", false, "stop when stdin reaches EOF (the parent closes the pipe, or dies)")
	fs.Parse(args)
	cfg.HistoryName, cfg.LedgerName = *histOut, *ledgerOut

	// Everything the command line can get wrong is found before an output file is created.
	plan, err := prepareClusterLoad(&cfg)
	if err != nil {
		return err
	}

	var files []*os.File
	closeAll := func() error {
		var first error
		for _, f := range files {
			if err := f.Close(); err != nil && first == nil {
				first = err
			}
		}
		files = nil
		return first
	}
	defer closeAll()
	var hw, lw io.Writer
	if *histOut != "" {
		f, err := os.Create(*histOut)
		if err != nil {
			return err
		}
		files, hw = append(files, f), f
	}
	if *ledgerOut != "" {
		f, err := os.Create(*ledgerOut)
		if err != nil {
			return err
		}
		files, lw = append(files, f), f
	}

	st := newStopper()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sig)
	go func() {
		<-sig
		st.stop("signal")
		signal.Stop(sig) // the drain can take as long as an operation deadline: a second signal ends the process at once
	}()
	if *stdinStop {
		go st.stopOnEOF(os.Stdin)
	}

	sum, err := plan.run(hw, lw, st)
	if err != nil {
		return err
	}
	if err := closeAll(); err != nil {
		return fmt.Errorf("closing the output files: %w", err)
	}
	fmt.Fprintf(os.Stderr, "cluster-load: stopped by %s: %d scheduled, %d dropped, %d unsent late, dispatch lag p99 %d us, loader_ok %v, %d protocol errors, %d bad hints\n",
		sum.StoppedBy, sum.Scheduled, sum.Dropped, sum.UnsentLate, sum.DispatchLagUS.P99, sum.LoaderOK, sum.ProtocolErrors, sum.BadHints)
	if err := writeJSON("", sum); err != nil {
		return err
	}
	if len(sum.WriteErrors) > 0 { // the summary is complete, but the files are not: the caller must not trust them
		return fmt.Errorf("the output files are incomplete: %s", strings.Join(sum.WriteErrors, "; "))
	}
	return nil
}

// loadEnv is what the clients share.
type loadEnv struct {
	cfg      *clusterLoadConfig
	s        *kvp.Schema
	wl       *workload.Def
	addrs    []string
	pace     pace
	valBytes int
	hist     *sink[hevent]
	ledger   *sink[ledgerRow]
	proto    *sampleLog // responses that break the protocol
	hints    *sampleLog // LeaderHints that are not endpoints
}

// sampleLog counts events and keeps the first few as samples.
type sampleLog struct {
	n       atomic.Int64
	mu      sync.Mutex
	samples []string
}

func (p *sampleLog) add(msg string) {
	p.n.Add(1)
	p.mu.Lock()
	if len(p.samples) < 8 {
		p.samples = append(p.samples, msg)
	}
	p.mu.Unlock()
}

type loadJob struct {
	idx   int64
	sched int64
	disp  int64
	op    string
	key   int
	id    uint64
	idle  bool
}

// loadPlan is a run whose command line and input files have been checked.
type loadPlan struct {
	cfg   *clusterLoadConfig
	pace  pace
	s     *kvp.Schema
	wl    *workload.Def
	mix   *workload.Mix
	addrs []string
}

// prepareClusterLoad checks cfg and reads the files it names (kvp.json, endpoints, workload).
func prepareClusterLoad(cfg *clusterLoadConfig) (*loadPlan, error) {
	pc, ok := paces[cfg.Pace]
	if !ok {
		return nil, fmt.Errorf("unknown --pace %q (immediate or polite)", cfg.Pace)
	}
	if cfg.Rate == 0 {
		return nil, fmt.Errorf("-rate is required")
	}
	if !(cfg.Rate > 0 && cfg.Rate <= maxRate) { // NaN fails the first comparison, +Inf the second
		return nil, fmt.Errorf("-rate must be above 0 and at most %d operations per second, not %v", maxRate, cfg.Rate)
	}
	if cfg.OpDeadline <= 0 || cfg.AttemptTO <= 0 || cfg.MaxDuration <= 0 {
		return nil, fmt.Errorf("-op-deadline, -attempt-timeout and -max-duration must be positive")
	}
	if cfg.HopPause < 0 {
		return nil, fmt.Errorf("-hop-pause must not be negative")
	}
	s, err := kvp.Load(cfg.KVP)
	if err != nil {
		return nil, err
	}
	// The clients read every response against the layouts of kvp.json (see strictBody).
	if len(s.ErrorBody) == 0 {
		return nil, fmt.Errorf("%s has no errorBody: cluster-load cannot check the responses against it", cfg.KVP)
	}
	for _, op := range []string{"HELLO", "GET", "PUT"} {
		if len(s.ResponseFields[op]) == 0 {
			return nil, fmt.Errorf("%s lists no response fields for %s: cluster-load cannot check the responses against it", cfg.KVP, op)
		}
	}
	addrs, err := kvAddrs(cfg.Endpoints)
	if err != nil {
		return nil, err
	}
	wl, err := workload.Load(cfg.Workload)
	if err != nil {
		return nil, err
	}
	if cfg.Clients > 0 {
		wl.Connections = cfg.Clients
	}
	mix := wl.NewMix()
	if len(mix.Names()) == 0 {
		return nil, fmt.Errorf("%s: the workload's mix is empty", cfg.Workload)
	}
	for _, n := range mix.Names() {
		if n != "GET" && n != "PUT" {
			return nil, fmt.Errorf("%s: cluster-load runs GET and PUT only, the mix has %s", cfg.Workload, n)
		}
	}
	return &loadPlan{cfg: cfg, pace: pc, s: s, wl: wl, mix: mix, addrs: addrs}, nil
}

// runClusterLoad prepares and runs the load; see (*loadPlan).run.
func runClusterLoad(cfg *clusterLoadConfig, hw, lw io.Writer, st *stopper) (*clusterSummary, error) {
	plan, err := prepareClusterLoad(cfg)
	if err != nil {
		return nil, err
	}
	return plan.run(hw, lw, st)
}

// run runs the load until st stops it (or --max-duration passes) and returns the summary once every
// request is done and the writers have drained. hw and lw may be nil (the events and rows are counted
// and dropped).
func (p *loadPlan) run(hw, lw io.Writer, st *stopper) (*clusterSummary, error) {
	cfg, s, wl, mix, addrs := p.cfg, p.s, p.wl, p.mix, p.addrs
	// Each run opens new sessions, so the ClientIds are random (KVP 1.9): a later run with the same
	// --seed against the same deployment must not look like retries of this one. The salt keeps the
	// seeded draw, so the request stream is still a function of --seed.
	var saltb [8]byte
	if _, err := crand.Read(saltb[:]); err != nil {
		return nil, err
	}
	salt := binary.BigEndian.Uint64(saltb[:])

	var ts unix.Timespec
	unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts)
	baseMono := ts.Nano() - int64(time.Since(base)) // CLOCK_MONOTONIC at this process's time origin

	env := &loadEnv{cfg: cfg, s: s, wl: wl, addrs: addrs, pace: p.pace, valBytes: max(8, wl.Values.Bytes),
		proto: &sampleLog{}, hints: &sampleLog{}}
	env.hist = newSink(hw, func() func([]byte, hevent) []byte {
		var idx int64
		return func(b []byte, e hevent) []byte {
			e.Index = idx
			idx++
			j, _ := json.Marshal(e)
			return append(append(b, j...), '\n')
		}
	}())
	env.ledger = newSink(lw, appendLedgerRow)

	n := wl.Connections
	queues := make([]chan *loadJob, n)
	busy := make([]atomic.Bool, n)
	clients := make([]*loadClient, n)
	var nextProc atomic.Int64
	var wg, ready sync.WaitGroup
	for ci := 0; ci < n; ci++ {
		queues[ci] = make(chan *loadJob, wl.MaxInFlightPerConnection)
		rng := rand.New(rand.NewPCG(cfg.Seed, uint64(ci)+1000))
		c := &loadClient{env: env, target: ci % len(addrs), clientID: (rng.Uint64() ^ salt) | 1, rng: rng,
			attemptTO: cfg.AttemptTO, connectTO: cfg.AttemptTO, statuses: map[string]int64{}}
		clients[ci] = c
		wg.Add(1)
		ready.Add(1)
		go func(ci int, c *loadClient) {
			defer wg.Done()
			defer c.close()
			proc := nextProc.Add(1)
			// Connect before the schedule starts: the first requests must not pay for 64 connects,
			// and must not hold up the dispatcher. A failure is not fatal; the first request retries.
			c.connect()
			ready.Done()
			for j := range queues[ci] {
				busy[ci].Store(true)
				row, typ := c.runJob(j, proc)
				busy[ci].Store(false)
				c.count(typ)
				if row.Sent && j.idle {
					c.idleLag = append(c.idleLag, row.Call-row.Sched)
				}
				env.ledger.push(row)
				if typ == "info" {
					proc = nextProc.Add(1) // a process that got no answer never invokes again (Jepsen rule)
				}
			}
		}(ci, c)
	}

	// The dispatcher: the workload's arrival process, requests dealt round-robin to the clients.
	rng := rand.New(rand.NewPCG(cfg.Seed, 0x1d10ad))
	chooser := wl.Chooser()
	ready.Wait()
	start := now() + int64(50*time.Millisecond)
	// shutdown ends the clients (each runs its queued requests to their deadlines first) and the writers.
	shutdown := func() (ledgerErr, histErr error) {
		for _, q := range queues {
			close(q)
		}
		wg.Wait()
		return env.ledger.finish(), env.hist.finish()
	}
	if cfg.ReadyFile != "" {
		b, _ := json.Marshal(map[string]any{"base_monotonic_ns": baseMono, "sched_start_ns": start})
		err := os.WriteFile(cfg.ReadyFile+".tmp", b, 0o644)
		if err == nil {
			err = os.Rename(cfg.ReadyFile+".tmp", cfg.ReadyFile)
		}
		if err != nil {
			st.stop("error")
			shutdown()
			return nil, err
		}
	}
	limit := time.AfterFunc(time.Duration(start+int64(cfg.MaxDuration)-now()), func() { st.stop("max-duration") })
	defer limit.Stop()
	dispLag := make([]int64, 0, 1<<16)
	var dropped int64
	t := start
	nextID := cfg.ValueIDBase
	for i := int64(0); !st.stopped(); i++ {
		gap := rng.ExpFloat64() / cfg.Rate
		if wl.Arrival == "constant" {
			gap = 1 / cfg.Rate
		}
		t += int64(gap * 1e9)
		waitUntil(st, baseMono, t)
		if st.stopped() {
			break
		}
		j := &loadJob{idx: i, sched: t, op: mix.Next(rng), key: chooser.Next(rng)}
		if j.op == "PUT" {
			j.id = nextID
			nextID++
		}
		qi := int(i % int64(n))
		j.idle = !busy[qi].Load() && len(queues[qi]) == 0
		if clusterDispatchHook != nil {
			clusterDispatchHook(i)
		}
		j.disp = now()
		dispLag = append(dispLag, max(0, j.disp-t))
		select {
		case queues[qi] <- j:
		default:
			// The client's queue is full: the request is never sent. It is offered work that failed.
			dropped++
			env.ledger.push(ledgerRow{Idx: j.idx, Op: j.op, Key: j.key, Sched: j.sched, Disp: j.disp, End: now()})
		}
	}
	scheduled := int64(len(dispLag))
	ledgerErr, histErr := shutdown() // every request already scheduled runs to its own deadline

	sum := &clusterSummary{BaseMonotonicNS: baseMono, SchedStartNS: start, Rate: cfg.Rate, Clients: n, Scheduled: scheduled,
		Dropped: dropped, Pace: cfg.Pace, Workload: wl.Name, History: cfg.HistoryName, Ledger: cfg.LedgerName,
		StoppedBy: st.why(), LedgerRows: env.ledger.n, HistoryEvents: env.hist.n,
		WriterBacklogPeak: map[string]int{"ledger": env.ledger.peak, "history": env.hist.peak},
		Counts:            map[string]int64{"ok": 0, "fail": 0, "info": 0, "dropped": dropped, "unsent_late": 0},
		Statuses:          map[string]int64{}}
	var idleLag []int64
	for _, c := range clients {
		for k, v := range c.counts {
			sum.Counts[k] += v
		}
		for k, v := range c.statuses {
			sum.Statuses[k] += v
		}
		idleLag = append(idleLag, c.idleLag...)
	}
	sum.UnsentLate = sum.Counts["unsent_late"]
	sum.ProtocolErrors = env.proto.n.Load()
	sum.ProtocolErrorSamples = append([]string{}, env.proto.samples...)
	sum.BadHints = env.hints.n.Load()
	sum.BadHintSamples = append([]string{}, env.hints.samples...)
	sum.IdlePickupLagUS, _ = summarizeLag(idleLag)
	var lagP99 int64
	sum.DispatchLagUS, lagP99 = summarizeLag(dispLag)

	sum.WriteErrors = []string{}
	if ledgerErr != nil {
		sum.WriteErrors = append(sum.WriteErrors, "ledger: "+ledgerErr.Error())
	}
	if histErr != nil {
		sum.WriteErrors = append(sum.WriteErrors, "history: "+histErr.Error())
	}
	problems := []string{}
	if scheduled == 0 {
		problems = append(problems, "nothing was scheduled")
	}
	if lagP99 > loaderLagLimitNs {
		problems = append(problems, fmt.Sprintf("dispatch lag p99 %.1f us > %d us", float64(lagP99)/1000, loaderLagLimitNs/1000))
	}
	if sum.LedgerRows != scheduled {
		problems = append(problems, fmt.Sprintf("the ledger has %d rows for %d scheduled requests", sum.LedgerRows, scheduled))
	}
	for _, e := range sum.WriteErrors {
		problems = append(problems, "writing the "+e)
	}
	sum.LoaderProblems, sum.LoaderOK = problems, len(problems) == 0
	return sum, nil
}

// ---------------------------------------------------------------- clients

// protoError is a response that breaks the protocol, as opposed to a connection that fails.
type protoError struct{ msg string }

func (e *protoError) Error() string { return "protocol error: " + e.msg }

type loadClient struct {
	env       *loadEnv
	target    int // index into env.addrs
	nc        net.Conn
	br        *bufio.Reader
	rid       uint64
	clientID  uint64
	seq       uint64
	rng       *rand.Rand
	attemptTO time.Duration
	connectTO time.Duration

	// results, read by the caller after the client's goroutine has ended
	counts   map[string]int64
	statuses map[string]int64
	idleLag  []int64
}

func (c *loadClient) count(typ string) {
	if c.counts == nil {
		c.counts = map[string]int64{}
	}
	c.counts[typ]++
}

func (c *loadClient) close() {
	if c.nc != nil {
		c.nc.Close()
		c.nc = nil
	}
}

func (c *loadClient) next() {
	c.close()
	c.target = (c.target + 1) % len(c.env.addrs)
}

// redirect moves to the hinted address; an unknown or empty hint moves to the next node.
func (c *loadClient) redirect(hint string) {
	c.close()
	if i := slices.Index(c.env.addrs, hint); i >= 0 && hint != "" {
		c.target = i
		return
	}
	c.target = (c.target + 1) % len(c.env.addrs)
}

// sleep pauses for g, but not past the instant until (ns on this process's clock).
func (c *loadClient) sleep(g gapRange, until int64) {
	d := g.min
	if g.span > 0 {
		d += time.Duration(c.rng.Int64N(int64(g.span)))
	}
	d = min(d, time.Duration(until-now()))
	if d > 0 {
		time.Sleep(d)
	}
}

func (c *loadClient) protocolError(msg string) error {
	err := &protoError{msg: strings.TrimPrefix(msg, "protocol error: ") + " (" + c.env.addrs[c.target] + ")"}
	c.env.proto.add(err.Error())
	return err
}

// badHint records a LeaderHint that is not one of the endpoints, with the node that sent it.
func (c *loadClient) badHint(hint string) {
	if len(hint) > 64 {
		hint = hint[:64] + "..."
	}
	c.env.hints.add(strconv.Quote(hint) + " from " + c.env.addrs[c.target])
}

// connect dials the current target and completes HELLO. A HELLO that is not answered OK, or whose
// answer is malformed, is a protocol error; a connection that fails is an ordinary error.
func (c *loadClient) connect() error {
	if c.nc != nil {
		return nil
	}
	nc, err := net.DialTimeout("tcp", c.env.addrs[c.target], c.connectTO)
	if err != nil {
		return err
	}
	nc.(*net.TCPConn).SetNoDelay(true)
	br := bufio.NewReaderSize(nc, 16<<10)
	nc.SetDeadline(time.Now().Add(c.attemptTO))
	c.rid = 1
	if _, err := nc.Write(c.env.s.Append(nil, c.rid, &kvp.Request{Op: "HELLO"})); err != nil {
		nc.Close()
		return err
	}
	r, frame, err := c.env.s.ReadResponse(br, nil)
	if err != nil {
		nc.Close()
		if errors.Is(err, kvp.ErrProtocol) {
			return c.protocolError("HELLO: " + err.Error())
		}
		return err
	}
	if r.RID != c.rid {
		nc.Close()
		return c.protocolError(fmt.Sprintf("HELLO: expected RequestId %d, got %d", c.rid, r.RID))
	}
	if r.Status != "OK" {
		nc.Close()
		return c.protocolError("HELLO answered " + r.Status)
	}
	if msg := strictBody(c.env.s, "HELLO", r, frame); msg != "" {
		nc.Close()
		return c.protocolError("HELLO: " + msg)
	}
	c.nc, c.br = nc, br
	return nil
}

// attempt sends req once to the current target and waits for its response. As on any connection
// with one request outstanding, the response must carry the request's RequestId and be well formed.
func (c *loadClient) attempt(req *kvp.Request) (*kvp.Response, error) {
	if err := c.connect(); err != nil {
		return nil, err
	}
	c.rid++
	rid := c.rid
	c.nc.SetDeadline(time.Now().Add(c.attemptTO))
	if _, err := c.nc.Write(c.env.s.Append(nil, rid, req)); err != nil {
		return nil, err
	}
	r, frame, err := c.env.s.ReadResponse(c.br, nil)
	if err != nil {
		if errors.Is(err, kvp.ErrProtocol) {
			return nil, c.protocolError(err.Error())
		}
		return nil, err
	}
	if r.RID != rid {
		return nil, c.protocolError(fmt.Sprintf("expected RequestId %d, got %d", rid, r.RID))
	}
	if msg := strictBody(c.env.s, req.Op, r, frame); msg != "" {
		return nil, c.protocolError(msg)
	}
	return r, nil
}

// strictBody checks what kvp.ReadResponse leaves lax, as a strict reading of the card's framing: the
// response bit, and the body against the layout kvp.json gives it, field by field and to the last byte
// (errorBody and the status's errorFields after Status when the status is not OK, the response fields of
// the message when it is). It returns "" for a well-formed response.
func strictBody(s *kvp.Schema, op string, r *kvp.Response, frame []byte) string {
	if frame[3]&s.RespBit == 0 {
		return "response opcode lacks the response bit"
	}
	body := frame[kvp.HeaderBytes:]
	var fields []kvp.Field
	if r.Status != "OK" {
		fields = append(append(fields, s.ErrorBody...), s.ErrorFields[r.Status]...)
	} else {
		if r.Op == "" {
			return "OK response for an unknown opcode"
		}
		fields = s.ResponseFields[r.Op]
	}
	end, ok := kvp.BodyEnd(fields, body, 2) // after Status
	if !ok {
		if r.Status != "OK" {
			return "truncated error body of " + r.Status
		}
		return "truncated " + r.Op + " response"
	}
	if end != len(body) {
		return fmt.Sprintf("%d trailing bytes in the %s response to %s", len(body)-end, r.Status, op)
	}
	return ""
}

// The Python recorder uses the same truncated SHA-256 for the preload and
// final reads. The write ID alone covers only the first eight bytes.
func valueFingerprint(v []byte) uint64 {
	sum := sha256.Sum256(v)
	return binary.BigEndian.Uint64(sum[:])
}

// runJob runs one scheduled request to a definite answer or to its deadline (the scheduled time plus
// --op-deadline) and returns its ledger row and how it ended (ok, fail, info or unsent_late).
func (c *loadClient) runJob(j *loadJob, proc int64) (ledgerRow, string) {
	env := c.env
	row := ledgerRow{Idx: j.idx, Op: j.op, Key: j.key, Sched: j.sched, Disp: j.disp}
	end := j.sched + int64(env.cfg.OpDeadline)
	if now() >= end {
		row.End = now()
		return row, "unsent_late"
	}
	key := append([]byte(env.cfg.KeyPrefix), env.wl.Key(j.key)...)
	req := kvp.Request{Op: j.op, Key: key}
	val := map[string]any{}
	f := "get"
	if j.op == "PUT" {
		f = "put"
		v := make([]byte, env.valBytes)
		binary.BigEndian.PutUint64(v, j.id)
		for o := 8; o < len(v); o += 8 {
			var w [8]byte
			binary.LittleEndian.PutUint64(w[:], c.rng.Uint64())
			copy(v[o:], w[:])
		}
		req.Value = v
		c.seq++
		req.Session, req.ClientID, req.Seq = true, c.clientID, c.seq
		val["v"], val["client_id"], val["seq"] = valueFingerprint(v), strconv.FormatUint(c.clientID, 10), c.seq
	}
	row.Call = now()
	env.hist.push(hevent{Time: row.Call, Process: proc, Type: "invoke", F: f, Key: string(key), Value: val})
	if clusterJobHook != nil {
		clusterJobHook(j.idx)
	}
	attempts, redirects, immediate := 0, 0, 0
	why := "deadline"
	// resend is the wait before a resend that has no pause of its own in the pace: the first freeResends
	// of a request go out at once, the later ones after --hop-pause.
	resend := func() {
		if env.cfg.HopPause > 0 && immediate >= freeResends {
			c.sleep(gapRange{min: env.cfg.HopPause}, end)
		}
		immediate++
	}
	// A request that is started is tried at least once, however little of its time is left (its
	// attempt then gets 1 ms): "sent" in the ledger means that a client really went for the server.
	for first := true; first || now() < end; first = false {
		attempts++
		rem := time.Duration(end - now())
		c.attemptTO = min(env.cfg.AttemptTO, max(rem, time.Millisecond))
		c.connectTO = c.attemptTO
		r, err := c.attempt(&req)
		if err != nil {
			why = "no answer: " + err.Error()
			c.next()
			c.sleep(env.pace.errGap, end)
			continue
		}
		switch r.Status {
		case "NOT_LEADER":
			redirects++
			if r.LeaderHint != "" && !slices.Contains(env.addrs, r.LeaderHint) {
				c.badHint(r.LeaderHint) // a hint must be an address of the endpoints file
			}
			c.redirect(r.LeaderHint)
			if r.LeaderHint == "" && !env.pace.emptyHintGap.none() {
				c.sleep(env.pace.emptyHintGap, end)
			} else {
				resend()
			}
			continue
		case "TIMEOUT", "UNAVAILABLE":
			why = r.Status
			if env.pace.stayOnTimeout {
				c.sleep(env.pace.indefiniteGap, end)
			} else {
				c.next()
				resend()
			}
			continue
		case "OVERLOADED":
			why = r.Status
			c.sleep(env.pace.overloadGap, end)
			continue
		}
		row.End = now()
		row.Status, row.Attempts, row.Redirects, row.Sent = r.Status, attempts, redirects, true
		row.Node = env.addrs[c.target]
		ev := hevent{Time: row.End, Process: proc, F: f, Key: string(key), Value: map[string]any{}}
		switch {
		case r.Status == "OK":
			ev.Type = "ok"
			ev.Value["status"], ev.Value["version"] = "OK", r.Version
			if f == "get" {
				ev.Value["v"] = valueFingerprint(r.Value)
			}
		case r.Status == "NOT_FOUND" || r.Status == "VERSION_MISMATCH":
			ev.Type = "ok"
			ev.Value["status"] = r.Status
		case env.s.Definite[r.Status]:
			// A definite error: the request had no effect. (A status the table does not know is not definite.)
			ev.Type = "fail"
			ev.Error = r.Status
		default:
			ev.Type = "info"
			ev.Error = r.Status
		}
		ev.Value["node"], ev.Value["attempts"], ev.Value["redirects"] = row.Node, attempts, redirects
		env.hist.push(ev)
		c.statuses[r.Status]++
		return row, ev.Type
	}
	row.End = now()
	row.Attempts, row.Redirects, row.Sent = attempts, redirects, true
	env.hist.push(hevent{Time: row.End, Process: proc, Type: "info", F: f, Key: string(key), Error: why,
		Value: map[string]any{"attempts": attempts, "redirects": redirects}})
	return row, "info"
}
