// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package process is what the commands of the server have in common as processes: they open their addresses, work until a signal tells
// them to stop, let what is under way come to its end, and exit with code 0.
package process

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"
)

// Limits are the time constants of a process; tests shorten them.
type Limits struct {
	Poll       time.Duration // how often the drain looks whether it is over
	Drain      time.Duration // the longest drain: the node agent kills after 60 s, and the next two follow
	Close      time.Duration // the budget of App.Close
	HTTPClose  time.Duration // the budget for closing the addresses
	ReadHeader time.Duration // the longest that a client may take to send the header of a request
}

var DefaultLimits = Limits{
	Poll:       50 * time.Millisecond,
	Drain:      54 * time.Second, // 54 + 2 + 2 s < 60 s
	Close:      2 * time.Second,
	HTTPClose:  2 * time.Second,
	ReadHeader: 30 * time.Second,
}

// Site is an address and what answers there.
type Site struct {
	Addr    string
	Handler http.Handler
}

// App is what a command runs.
type App struct {
	Sites []Site
	Start func()                          // begins the work; the addresses are open by then
	Leave func()                          // the signal has come: what is under way goes on, and nothing more is to begin
	Done  func() bool                     // nothing is under way
	Close func(ctx context.Context) error // the work is done, or the drain has taken too long
}

// Run runs the app until a signal arrives and returns the exit code. Whatever happens after the signal, the code is 0: work that does not
// end in time is no reason to look like a crash.
func Run(app App, sigCh <-chan os.Signal, lim Limits, log *slog.Logger) int {
	servers, failed, err := serve(app.Sites, lim, log)
	if err != nil {
		log.Error("listen failed", "error", err.Error())
		return 1
	}
	app.Start()
	select {
	case sig := <-sigCh:
		log.Info("signal received; draining", "signal", sig.String())
	case err := <-failed:
		log.Error("a listener failed", "error", err.Error())
		shutdown(servers, lim.HTTPClose)
		return 1
	}

	app.Leave()
	begin := time.Now()
	// The first look comes after one interval: what was let in just before Leave and is not counted yet will be counted by then.
	for time.Sleep(lim.Poll); !app.Done(); time.Sleep(lim.Poll) {
		if time.Since(begin) >= lim.Drain {
			log.Warn("the drain has taken too long", "limit_ms", lim.Drain.Milliseconds())
			break
		}
	}
	log.Info("drained", "waited_ms", time.Since(begin).Milliseconds())

	ctx, cancel := context.WithTimeout(context.Background(), lim.Close)
	defer cancel()
	if err := app.Close(ctx); err != nil {
		log.Warn("closing failed", "error", err.Error())
	}
	shutdown(servers, lim.HTTPClose)
	log.Info("exit", "code", 0)
	return 0
}

// serve opens all addresses, or none if one of them cannot be opened, and answers there. A server that ends by itself reports why.
func serve(sites []Site, lim Limits, log *slog.Logger) ([]*http.Server, <-chan error, error) {
	var listeners []net.Listener
	for _, site := range sites {
		ln, err := net.Listen("tcp", site.Addr)
		if err != nil {
			for _, open := range listeners {
				open.Close()
			}
			return nil, nil, err
		}
		listeners = append(listeners, ln)
		log.Info("listening", "addr", ln.Addr().String())
	}
	failed := make(chan error, len(sites))
	servers := make([]*http.Server, len(sites))
	httpLog := slog.NewLogLogger(log.Handler(), slog.LevelWarn)
	for i, site := range sites {
		// No WriteTimeout and no IdleTimeout: a stream lives as long as its generation, and clients keep their connections.
		s := &http.Server{Handler: site.Handler, ReadHeaderTimeout: lim.ReadHeader, ErrorLog: httpLog}
		servers[i] = s
		go func() {
			if err := s.Serve(listeners[i]); !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		}()
	}
	return servers, failed, nil
}

// shutdown closes the addresses and the idle connections, and after the budget the connections that are still busy.
func shutdown(servers []*http.Server, budget time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	var wg sync.WaitGroup
	for _, s := range servers {
		wg.Go(func() {
			if s.Shutdown(ctx) != nil {
				s.Close()
			}
		})
	}
	wg.Wait()
}

// CheckAddr refuses an address without a port, or with one that the task reserves (deploy.md Section 5).
func CheckAddr(addr string, reserved []int) error {
	_, digits, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("listen address %q: %w", addr, err)
	}
	port, err := strconv.Atoi(digits)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("listen address %q: bad port", addr)
	}
	if slices.Contains(reserved, port) {
		return fmt.Errorf("listen address %q: port %d is reserved", addr, port)
	}
	return nil
}

// Vocab is the tokenizer vocabulary that belongs to the executable: in share/ next to its bin/ (the layout of .idd-build/), else that of
// the shared components of the nodes.
func Vocab() string {
	const name = "simtok-v0.merges"
	if exe, err := os.Executable(); err == nil {
		path := filepath.Join(filepath.Dir(exe), "..", "share", name)
		if _, err := os.Stat(path); err == nil {
			return path
		}
	}
	return "/opt/infracraftbench/share/" + name
}
