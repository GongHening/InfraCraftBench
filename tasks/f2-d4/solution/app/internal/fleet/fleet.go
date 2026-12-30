// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package fleet runs the jobs of the gateway on the workers. To the API it is one engine (shared.Engine), whatever happens to a single
// replica: the fleet keeps the tokens of every job, and when a replica is lost, falls silent or shuts down, the job goes on at another
// one after the last token that has arrived here. All devices of a deployment compute the same function, so the client sees a pause
// and nothing else.
//
// Every job has a goroutine of its own (run), which finds a replica for it (route.go) and follows the answer of the worker. Two kinds of
// goroutines look after the rest: one per replica asks for its state all the time (monitor), and one compares the answers of all jobs
// with the clock (watch). The mutex of the fleet guards everything that they share.
package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"f2ref/internal/link"
	"f2ref/internal/prefix"
	"f2ref/internal/shared"
)

const (
	pollEvery   = 250 * time.Millisecond // between two questions for the state of a replica
	pollTimeout = 500 * time.Millisecond
	pollMisses  = 3 // so many unanswered questions in a row, and the replica counts as down; a refused connection does at once
	dialTimeout = 700 * time.Millisecond
	maxLosses   = 3 // so often in a row a job may lose its replica without a new token: it may be the job itself that no replica survives
)

// Worker is where the worker of a node listens.
type Worker struct {
	Node string `json:"node"`
	Addr string `json:"addr"`
}

// Config is the configuration of a fleet. Zero durations stand for the defaults named in the comments.
type Config struct {
	Workers []Worker
	Model   string // the served model, as the prefix caches know it
	Log     *slog.Logger

	Silence   time.Duration // a worker that sends nothing for so long is lost; default 1 s
	MoveDelay time.Duration // how long jobs stay at a worker that shuts down before they move; default 1 s
	Patience  time.Duration // how long a job waits for a replica that can take it; default 30 s
}

// Fleet implements shared.Engine.
type Fleet struct {
	cfg  Config
	log  *slog.Logger
	ctx  context.Context // ends with Close
	stop context.CancelFunc

	mu       sync.Mutex // guards the fields below and those of the replicas and placements
	replicas []*replica // the slice itself never changes
	next     int        // the replica that comes first when several cost the same
	jobs     map[uint64]*job
	lastID   uint64
	limit    int  // ContextLimit()
	width    int  // BlockTokens(); the devices are all alike
	settled  bool // Settle has been called
}

var _ shared.Engine = (*Fleet)(nil)

// replica is what the gateway knows about a worker.
type replica struct {
	Worker
	client *http.Client

	alive  bool           // it answers
	misses int            // questions in a row that it has not answered in time
	state  link.State     // its last answer
	past   shared.Figures // the counters of its processes that have ended

	active   int           // the jobs that it has
	contexts int           // the lengths of their contexts added up; a beginning that they share counts for each of them
	pending  int           // the input tokens that it has to write before all of them have their next token
	private  int           // current blocks of assigned jobs outside their shareable prompt prefixes
	claims   prefix.Claims // all of their shareable prompt blocks, counted once per key
	trial    time.Time     // when it last got a job although it is slow
}

// job is a request on its way through the replicas.
type job struct {
	id        uint64
	spec      shared.Job // Known grows with every token that arrives
	keys      []prefix.Key
	events    chan shared.Event
	ctx       context.Context
	cancel    context.CancelFunc
	cancelled bool       // the client went away
	final     bool       // the last token has arrived
	at        *placement // nil while no replica has the job
}

// placement is a job at a replica.
type placement struct {
	*replica
	boot, uptime int64              // copied from the offer that won this placement
	miss         int                // the input tokens that the prefix cache of the replica did not have
	size         int                // current admission size before sharing, in blocks
	keys         []prefix.Key       // the prefix claims held by this placement, nil after a flush
	tokens       int                // received from this replica
	silent       int                // rounds of watch since the last line
	leaving      int                // rounds of watch since the worker has said that it shuts down, and 1; 0 before that
	moving       bool               // the job is taken away from the worker because it can go on elsewhere
	cancel       context.CancelFunc // takes the job away
}

// New returns a fleet that has not started: Start begins to ask the workers for their state.
func New(cfg Config) (*Fleet, error) {
	if len(cfg.Workers) == 0 {
		return nil, errors.New("fleet: no workers")
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	orDefault(&cfg.Silence, time.Second)
	orDefault(&cfg.MoveDelay, time.Second)
	orDefault(&cfg.Patience, 30*time.Second)
	f := &Fleet{cfg: cfg, log: cfg.Log, jobs: make(map[uint64]*job)}
	f.ctx, f.stop = context.WithCancel(context.Background())
	for _, w := range cfg.Workers {
		// A pool of its own for each worker: when one is lost, the idle connections to it go and no others.
		transport := &http.Transport{DialContext: (&net.Dialer{Timeout: dialTimeout}).DialContext,
			MaxIdleConnsPerHost: 128, IdleConnTimeout: time.Minute, DisableCompression: true}
		f.replicas = append(f.replicas, &replica{Worker: w, client: &http.Client{Transport: transport}, claims: make(prefix.Claims)})
	}
	return f, nil
}

func orDefault(d *time.Duration, value time.Duration) {
	if *d <= 0 {
		*d = value
	}
}

// Start begins to ask the workers for their state. It is called once.
func (f *Fleet) Start() {
	for _, r := range f.replicas {
		go f.monitor(r)
	}
	go f.watch()
}

// ---- the shared.Engine interface ----

// Submit starts a job. It never waits: the job looks for a replica on its own.
func (f *Fleet) Submit(spec *shared.Job) (*shared.Handle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ctx.Err() != nil {
		return nil, shared.ErrShuttingDown
	}
	if !f.started() {
		return nil, shared.ErrNotReady
	}
	f.lastID++
	j := &job{id: f.lastID, spec: *spec, events: make(chan shared.Event, spec.MaxTokens+1)}
	j.ctx, j.cancel = context.WithCancel(f.ctx)
	f.jobs[j.id] = j
	go f.run(j, f.width)
	return &shared.Handle{ID: j.id, Events: j.events}, nil
}

// Cancel ends a job whose client went away. The worker notices that nobody follows its answer any more.
func (f *Fleet) Cancel(h *shared.Handle) {
	if h == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if j := f.jobs[h.ID]; j != nil {
		j.cancelled = true
		j.cancel()
	}
}

// Started reports that some replica accepts jobs.
func (f *Fleet) Started() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.started()
}

func (f *Fleet) started() bool {
	for _, r := range f.replicas {
		if r.alive && r.state.Started {
			return true
		}
	}
	return false
}

// Loaded reports that every replica is up, has the model on its device and stays.
func (f *Fleet) Loaded() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.replicas {
		if !r.alive || !r.state.Loaded || r.state.Leaving {
			return false
		}
	}
	return true
}

// ContextLimit is the limit of the devices; 0 before the first of them has a model.
func (f *Fleet) ContextLimit() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limit
}

// BlockTokens is the size of the KV blocks; 0 before the first replica has a model.
func (f *Fleet) BlockTokens() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.width
}

// Idle reports that there is no job.
func (f *Fleet) Idle() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.jobs) == 0
}

// Flush releases every block that no job needs on every replica that is up, and returns the number of blocks that are still held.
func (f *Fleet) Flush(ctx context.Context) (int, error) {
	used, errs := make([]link.Flushed, len(f.replicas)), make([]error, len(f.replicas))
	f.each(func(i int, r *replica) {
		errs[i] = r.call(ctx, http.MethodPost, link.FlushPath, nil, &used[i])
		if errs[i] == nil {
			f.locked(func() { f.flushed(r) })
		}
	})
	total := 0
	for i, err := range errs {
		var netErr *net.OpError
		switch {
		case err == nil:
			total += used[i].KVBlocksUsed
		case errors.As(err, &netErr) && netErr.Op == "dial": // the worker is not up, and neither is its cache
		default:
			return 0, fmt.Errorf("fleet: flushing %s: %w", f.replicas[i].Node, err)
		}
	}
	return total, nil
}

// Settle keeps the jobs where they are, except when they lose their replica. The gateway calls it when it is told to shut down: the
// workers may shut down for the same reason, and then no place is better than the present one.
func (f *Fleet) Settle() {
	f.mu.Lock()
	f.settled = true
	f.mu.Unlock()

	// A worker normally leaves on a short deadline. Only a deployment-wide
	// shutdown needs the full drain interval for the accepted requests.
	ctx, cancel := context.WithTimeout(f.ctx, pollTimeout)
	defer cancel()
	f.each(func(_ int, r *replica) {
		var ack struct{}
		if err := r.call(ctx, http.MethodPost, link.SettlePath, nil, &ack); err != nil {
			f.log.Warn("cannot confirm shutdown with worker", "node", r.Node, "error", err)
		}
	})
}

// Close stops the fleet. The jobs that are left fail; the workers notice that nobody follows them.
func (f *Fleet) Close(ctx context.Context) error {
	f.stop()
	for !f.Idle() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

// Figures adds up the numbers of the replicas; it reports false when none of them answers. The counters go on from where a process
// ended, so they never fall while the gateway is up. A job that no replica has yet waits in the queue as well.
func (f *Fleet) Figures(ctx context.Context) (shared.Figures, bool) {
	answered := make([]bool, len(f.replicas))
	f.each(func(i int, r *replica) { answered[i] = f.ask(ctx, r) == nil })
	f.mu.Lock()
	defer f.mu.Unlock()
	var sum shared.Figures
	up := false
	for i, r := range f.replicas {
		now := r.state.Figures
		if answered[i] {
			up = true
		} else {
			now = counters(now)
		}
		sum.Add(now)
		sum.Add(r.past)
	}
	for _, j := range f.jobs {
		if j.at == nil && len(j.spec.Known) == 0 {
			sum.QueueDepth++
		}
	}
	return sum, up
}

// ---- jobs ----

// outcome is how the time of a job at a replica ended.
type outcome int

const (
	over    outcome = iota // the job has ended or was cancelled
	moved                  // the worker shuts down: the job goes on elsewhere
	refused                // the worker has not taken the job: it is not there or not ready
	lost                   // the worker had the job and is gone, has fallen silent or has given it up
)

// run is the life of a job. width is the size of the KV blocks.
func (f *Fleet) run(j *job, width int) {
	defer f.end(j)
	j.keys = prefix.Keys(f.cfg.Model, j.spec.Prompt, width)
	losses := 0
	last := time.Now() // when a replica had the job last
	var avoid *replica // the one that has just failed it
	for {
		p := f.place(j, avoid, last.Add(f.cfg.Patience))
		if p == nil {
			f.giveUp(j, shared.ErrNotReady)
			return
		}
		how := f.follow(j, p)
		f.leave(j, p)
		if how != refused {
			last = time.Now()
		}
		if p.tokens > 0 {
			losses = 0
		}
		avoid = p.replica
		switch how {
		case over:
			return
		case refused:
			j.pause()
		case lost:
			if losses++; losses > maxLosses {
				f.giveUp(j, shared.ErrDevice)
				return
			}
		}
	}
}

// follow sends the job to the worker and passes on what the worker answers.
func (f *Fleet) follow(j *job, p *placement) outcome {
	ctx, cancel := context.WithCancel(j.ctx)
	defer cancel()
	f.locked(func() { p.cancel = cancel })
	body, err := json.Marshal(link.Assignment{Job: j.spec, Boot: p.boot, Uptime: p.uptime})
	if err != nil {
		return f.ended(j, p, refused, err)
	}
	resp, err := p.send(ctx, http.MethodPost, link.JobsPath, body)
	if err != nil {
		return f.ended(j, p, refused, err)
	}
	defer resp.Body.Close()
	lines := json.NewDecoder(resp.Body)
	for {
		var l link.Line
		if err := lines.Decode(&l); err != nil { // the end of the answer comes here too
			return f.ended(j, p, lost, err)
		}
		if l.Failed || l.Index > 0 && l.Index != len(j.spec.Known)+1 {
			return f.ended(j, p, lost, fmt.Errorf("the worker has given the job up or sent token %d", l.Index))
		}
		f.locked(func() { f.received(j, p, l) })
		if l.Index > 0 {
			j.final = l.Finish != ""
			j.events <- shared.Event{Index: l.Index, Token: l.Token, Text: l.Text, Final: j.final, Finish: l.Finish, At: time.Now()}
		}
	}
}

// received notes what a line says about the job and its place.
func (f *Fleet) received(j *job, p *placement, l link.Line) {
	p.silent = 0
	if l.Leaving {
		p.leaving = 1
		p.state.Leaving = true
	}
	if l.Index > 0 {
		if p.tokens == 0 {
			p.pending -= p.miss
		}
		p.tokens++
		p.contexts++
		j.spec.Known = append(j.spec.Known, l.Token)
		size := j.spec.AdmissionBlocks(f.width, len(j.spec.Known))
		p.private += size - p.size
		p.size = size
	}
}

// ended says what the end of an answer means: how, unless the job has all its tokens or was taken away on purpose.
func (f *Fleet) ended(j *job, p *placement, how outcome, err error) outcome {
	if j.final || j.ctx.Err() != nil {
		return over
	}
	f.mu.Lock()
	moving := p.moving
	f.mu.Unlock()
	if moving {
		f.log.Info("a job moves", "tag", j.spec.Tag, "from", p.Node, "tokens", len(j.spec.Known))
		return moved
	}
	f.log.Warn("a replica has failed a job", "node", p.Node, "tag", j.spec.Tag, "tokens", len(j.spec.Known), "error", err.Error())
	return how
}

// pause waits a moment before the next attempt to place the job.
func (j *job) pause() {
	select {
	case <-time.After(placeEvery):
	case <-j.ctx.Done():
	}
}

// giveUp ends a job that has not got its last token. ErrNotReady is only for a job that has not begun: its client may ask again.
func (f *Fleet) giveUp(j *job, reason error) {
	f.mu.Lock()
	cancelled := j.cancelled
	f.mu.Unlock()
	if cancelled {
		return
	}
	if len(j.spec.Known) > 0 {
		reason = shared.ErrDevice
	}
	f.log.Error("a job is given up", "tag", j.spec.Tag, "tokens", len(j.spec.Known), "error", reason.Error())
	j.events <- shared.Event{Err: reason, At: time.Now()}
}

func (f *Fleet) end(j *job) {
	j.cancel()
	f.locked(func() { delete(f.jobs, j.id) })
	close(j.events)
}

func (f *Fleet) locked(do func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	do()
}

// ---- the replicas ----

// monitor asks a replica for its state for ever.
func (f *Fleet) monitor(r *replica) {
	tick := time.NewTicker(pollEvery)
	defer tick.Stop()
	for f.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(f.ctx, pollTimeout)
		if err := f.ask(ctx, r); err != nil && f.ctx.Err() == nil {
			f.locked(func() {
				r.misses++
				if r.misses >= pollMisses || !errors.Is(err, context.DeadlineExceeded) {
					f.down(r, err)
				}
			})
		}
		cancel()
		select {
		case <-tick.C:
		case <-f.ctx.Done():
		}
	}
}

// ask asks a replica for its state.
func (f *Fleet) ask(ctx context.Context, r *replica) error {
	var s link.State
	if err := r.call(ctx, http.MethodGet, link.StatePath, nil, &s); err != nil {
		return err
	}
	f.locked(func() { f.heard(r, s) })
	return nil
}

// heard notes an answer of a replica. The answers of a process can overtake each other: the latest one counts.
func (f *Fleet) heard(r *replica, s link.State) {
	if s.BlockTokens <= 0 || s.ContextLimit <= 0 {
		s.Started, s.Loaded = false, false
	}
	switch {
	case s.Boot < r.state.Boot:
		return // a delayed reply of an earlier process
	case s.Boot != r.state.Boot: // a new process counts from 0
		r.past.Add(counters(r.state.Figures))
	case s.Uptime < r.state.Uptime:
		return
	}
	if !r.alive {
		f.log.Info("a replica is up", "node", r.Node, "started", s.Started, "loaded", s.Loaded)
	}
	r.alive, r.misses, r.state = true, 0, s
	if s.Started {
		f.limit, f.width = s.ContextLimit, s.BlockTokens
	}
}

// down notes that a replica does not answer: no job goes there until it does again.
func (f *Fleet) down(r *replica, err error) {
	if r.alive {
		f.log.Warn("a replica is down", "node", r.Node, "error", err.Error())
	}
	r.alive = false
	r.client.CloseIdleConnections()
}

// counters returns the figures that only grow.
func counters(n shared.Figures) shared.Figures {
	n.QueueDepth, n.KVBlocksUsed, n.CacheBlocks = 0, 0, 0
	return n
}

var errSilent = errors.New("the worker has sent nothing for too long")

// watch looks at every job in the rhythm of the heartbeats: it takes the job away from a worker that has fallen silent, and from one
// that shuts down once another replica can go on. It counts its own rounds and reads no clock, so a pause of the gateway itself does not
// look like the silence of all workers.
func (f *Fleet) watch() {
	tick := time.NewTicker(link.Heartbeat)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
		case <-f.ctx.Done():
			return
		}
		f.mu.Lock()
		for _, j := range f.jobs {
			p := j.at
			if p == nil || p.cancel == nil {
				continue
			}
			if p.silent++; time.Duration(p.silent)*link.Heartbeat > f.cfg.Silence {
				f.down(p.replica, errSilent)
				p.cancel()
				continue
			}
			if p.leaving == 0 && p.state.Leaving {
				p.leaving = 1
			}
			if p.leaving > 0 {
				if p.leaving++; time.Duration(p.leaving)*link.Heartbeat > f.cfg.MoveDelay && !f.settled && f.elsewhere(p.replica) {
					p.moving = true
					p.cancel()
				}
			}
		}
		f.mu.Unlock()
	}
}

// elsewhere reports that another replica can take jobs and stays.
func (f *Fleet) elsewhere(than *replica) bool {
	for _, r := range f.replicas {
		if r != than && r.alive && r.state.Loaded && !r.state.Leaving {
			return true
		}
	}
	return false
}

// each runs do for every replica that is up, all at the same time, and waits for the end.
func (f *Fleet) each(do func(i int, r *replica)) {
	f.mu.Lock()
	var up []int
	for i, r := range f.replicas {
		if r.alive {
			up = append(up, i)
		}
	}
	f.mu.Unlock()
	var wg sync.WaitGroup
	for _, i := range up {
		wg.Go(func() { do(i, f.replicas[i]) })
	}
	wg.Wait()
}

// send sends a request to the worker. The answer has the status 200.
func (r *replica) send(ctx context.Context, method, path string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+r.Addr+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("%s answers %s with %s", r.Node, path, resp.Status)
	}
	return resp, nil
}

// call sends a request and reads the JSON body of the answer.
func (r *replica) call(ctx context.Context, method, path string, body []byte, answer any) error {
	resp, err := r.send(ctx, method, path, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, answer)
}
