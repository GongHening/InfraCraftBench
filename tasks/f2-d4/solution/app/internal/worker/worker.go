// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package worker is the HTTP side of a worker process: it hands the jobs of the gateway to the engine and streams the tokens back
// (package link).
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"f2ref/internal/link"
	"f2ref/internal/prefix"
	"f2ref/internal/shared"
)

// flushTimeout ends a flush that the engine does not answer; the gateway waits a little longer.
const flushTimeout = 4 * time.Second

// The gateway moves a silent job after a second. Discard the old assignment
// on waking, including a job that was waiting for this process to read it.
const staleAfter = 2 * time.Second

// Leave time for the final engine and HTTP closes inside the 20 s limit.
const restartDrain = 14 * time.Second

// Engine is the engine as the worker uses it (implemented by engine.Engine).
type Engine interface {
	shared.Engine
	Memory() (blockTokens, blocks int)
	Match(keys []prefix.Key) int
	CacheBlocks() int
	Slowdown() float64
}

// Config is what New needs.
type Config struct {
	Engine  Engine
	Figures func() shared.Figures // what the engine has told its observer
	Log     *slog.Logger
}

// Server serves the gateway.
type Server struct {
	Config
	boot    time.Time
	leaving chan struct{} // closed by Leave

	mu      sync.Mutex
	jobs    int
	idle    time.Time // when the last job ended
	left    time.Time // when this worker received SIGTERM
	settled bool      // the gateway received SIGTERM too
}

// New returns the server. Leave is called at most once, all other methods as often as needed.
func New(cfg Config) *Server {
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	now := time.Now()
	return &Server{Config: cfg, boot: now, idle: now, leaving: make(chan struct{})}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+link.JobsPath, s.serveJob)
	mux.HandleFunc("POST "+link.MatchPath, s.match)
	mux.HandleFunc("GET "+link.StatePath, func(w http.ResponseWriter, _ *http.Request) { answer(w, s.state()) })
	mux.HandleFunc("POST "+link.FlushPath, s.flush)
	mux.HandleFunc("POST "+link.SettlePath, func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		s.settled = true
		s.mu.Unlock()
		answer(w, struct{}{})
	})
	return mux
}

// Leave tells the gateway, with its next line to every job and in every state, that this worker shuts down. The jobs go on, and new ones
// are still served: the gateway sends them only when it has nowhere else to go.
func (s *Server) Leave() {
	s.mu.Lock()
	s.left = time.Now()
	s.idle = s.left
	s.mu.Unlock()
	close(s.leaving)
}

// Drained reports when the worker may close. A single-node restart must
// also finish when a long job has not observed its handoff yet.
func (s *Server) Drained(quiet time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.jobs == 0 && time.Since(s.idle) >= quiet ||
		!s.settled && !s.left.IsZero() && time.Since(s.left) >= restartDrain
}

// IdleFor is the time without any job, counted from Leave at the earliest.
func (s *Server) IdleFor() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobs > 0 {
		return 0
	}
	return time.Since(s.idle)
}

func (s *Server) count(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs += n
	s.idle = time.Now()
}

func (s *Server) state() link.State {
	// Startup publishes the model and block layout before setting Started.
	// Read that flag first so an offer never advertises a zero block size.
	started := s.Engine.Started()
	width, blocks := s.Engine.Memory()
	st := link.State{Boot: s.boot.UnixNano(), Uptime: int64(time.Since(s.boot)), Started: started, Loaded: started && s.Engine.Loaded(),
		ContextLimit: s.Engine.ContextLimit(), BlockTokens: width, KVTokens: width * blocks, Slowdown: s.Engine.Slowdown(), Figures: s.Figures()}
	st.Figures.CacheBlocks = s.Engine.CacheBlocks()
	select {
	case <-s.leaving:
		st.Leaving = true
	default:
	}
	return st
}

func (s *Server) match(w http.ResponseWriter, r *http.Request) {
	var keys []prefix.Key
	if !read(w, r, &keys) {
		return
	}
	answer(w, link.Offer{State: s.state(), HitBlocks: s.Engine.Match(keys)})
}

func (s *Server) flush(w http.ResponseWriter, r *http.Request) {
	if !s.Engine.Started() { // nothing is on the device yet
		answer(w, link.Flushed{})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), flushTimeout)
	defer cancel()
	used, err := s.Engine.Flush(ctx)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	answer(w, link.Flushed{KVBlocksUsed: used})
}

// serveJob runs one job. The answer ends when the engine has closed the events: then the device has got back what the job held. A gateway
// that goes away cancels the job, also while it waits.
func (s *Server) serveJob(w http.ResponseWriter, r *http.Request) {
	var assignment link.Assignment
	if !read(w, r, &assignment) {
		return
	}
	// Both timestamps use this process's monotonic clock. The nodes
	// need no common time base.
	last := s.boot.Add(time.Duration(assignment.Uptime))
	age := time.Since(last)
	if assignment.Boot != s.boot.UnixNano() || age < 0 || age >= staleAfter {
		http.Error(w, "expired placement", http.StatusServiceUnavailable)
		return
	}
	if r.Context().Err() != nil {
		return
	}
	s.count(1)
	defer s.count(-1)
	h, err := s.Engine.Submit(&assignment.Job)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, shared.ErrNotReady) || errors.Is(err, shared.ErrShuttingDown) {
			code = http.StatusServiceUnavailable
		}
		http.Error(w, err.Error(), code)
		return
	}
	ended := false
	defer func() {
		if !ended {
			s.Engine.Cancel(h)
		}
	}()
	w.Header().Set("Content-Type", "application/x-ndjson")
	out := json.NewEncoder(w)
	flusher := http.NewResponseController(w)
	beat := time.NewTicker(link.Heartbeat)
	defer beat.Stop()
	leaving := s.leaving
	line := link.Line{} // the first line goes out at once: it says that the job has arrived
	for {
		// After SIGCONT, the gateway may already have moved this job.
		// Cancel even if the socket has yet to report its peer's close.
		if time.Since(last) >= staleAfter || r.Context().Err() != nil {
			return
		}
		last = time.Now()
		if out.Encode(line) != nil || flusher.Flush() != nil {
			return
		}
		select {
		case ev, ok := <-h.Events:
			if !ok {
				ended = true
				return
			}
			line = link.Line{Index: ev.Index, Token: ev.Token, Text: ev.Text, Finish: ev.Finish, Failed: ev.Err != nil}
		case <-leaving:
			leaving = nil
			line = link.Line{Leaving: true}
		case <-beat.C:
			line = link.Line{}
		case <-r.Context().Done():
			return
		}
	}
}

// read reads the JSON body of a request to its end: only then does net/http notice that the gateway closes the connection.
func read(w http.ResponseWriter, r *http.Request, into any) bool {
	raw, err := io.ReadAll(r.Body)
	if err == nil {
		err = json.Unmarshal(raw, into)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func answer(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
