// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command f2ref-server is the F2 Go reference: the chat completion API (llm), the admin API with /metrics (admin, metrics) and the
// engine that drives the SimAccel device, in one process with two listeners (or one, when both addresses are the same).
//
// Start-up order (the listeners come before the engine, so that a request that arrives while the model loads gets its 503 and the
// deployment tool finds the addresses open): parameters, logger, tokenizer, metrics, device client and engine, API, admin, listeners,
// engine start, wait for a signal. A SIGTERM or SIGINT drains the requests in flight and exits with code 0.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"f2ref"
	"f2ref/internal/api"
	"f2ref/internal/device"
	"f2ref/internal/engine"
	"f2ref/internal/ops"
	"f2ref/internal/params"
	"f2ref/internal/shared"
	"f2ref/internal/simtok"
	"f2ref/internal/textstream"
)

const (
	serviceName  = "f2ref"                // the "service" member of the log lines; also the name of the node-agent service
	chatPath     = "/v1/chat/completions" // the one path of the llm service
	defaultVocab = "/opt/infracraftbench/share/simtok-v0.merges"
)

// limits are the time constants of the process; tests shorten them.
type limits struct {
	idlePoll    time.Duration // the engine reads the device state this often while idle
	drainPoll   time.Duration // how often the drain looks at the number of requests in flight
	drainMax    time.Duration // the longest drain: the node agent kills at 60 s, and Close and Shutdown follow
	engineClose time.Duration // the budget of Engine.Close
	httpClose   time.Duration // the budget of Shutdown of the HTTP servers
	readHeader  time.Duration // the longest a client may take to send the header of a request
}

var defaultLimits = limits{
	idlePoll:    500 * time.Millisecond,
	drainPoll:   50 * time.Millisecond,
	drainMax:    54 * time.Second, // 54 + 2 + 2 s < the 60 s grace period of the node agent
	engineClose: 2 * time.Second,
	httpClose:   2 * time.Second,
	readHeader:  30 * time.Second,
}

func main() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT) // first: a SIGTERM during start-up is kept, not fatal
	os.Exit(run(os.Args[1:], sigCh, realDeps(), defaultLimits, os.Stderr))
}

// ---- what the command needs from the other packages (the real ones in realDeps, fakes in the tests)

type tokenizer interface {
	EncodeChat(msgs []shared.Message) ([]uint32, error)
	Fingerprint() uint64
	TokenBytes() [][]byte
}

type startable interface {
	shared.Engine
	Start()
}

type chatAPI interface {
	Handler() http.Handler
	BeginShutdown()
	ShuttingDown() bool
	InFlight() int
}

type deps struct {
	loadTokenizer func(vocabPath string) (tokenizer, error)
	newEngine     func(o *options, lim limits, tok tokenizer, obs shared.EngineObserver, log *slog.Logger) (startable, error)
	newAPI        func(p *params.Params, tok tokenizer, eng shared.Engine, obs shared.RequestObserver, log *slog.Logger) chatAPI
}

func realDeps() deps {
	return deps{
		loadTokenizer: func(path string) (tokenizer, error) {
			t, err := simtok.Load(path)
			if err != nil {
				return nil, err
			}
			// Never closed: the process exits right after the drain, and a Close that raced a late EncodeChat would crash it.
			return t, nil
		},
		newEngine: func(o *options, lim limits, tok tokenizer, obs shared.EngineObserver, log *slog.Logger) (startable, error) {
			dev, err := device.Dial(o.deviceSocket)
			if err != nil {
				return nil, err
			}
			return engine.New(dev, engine.Config{
				Continuous:       true,
				Prefix:           true,
				ModelID:          o.modelID,
				ModelPath:        o.modelPath,
				VocabFingerprint: tok.Fingerprint(),
				NewStream:        textstream.Factory(tok.TokenBytes()),
				PrefillChunk:     o.prefillChunk,
				ReserveCap:       o.reserveCap,
				FormWindow:       o.formWindow,
				IdlePoll:         lim.idlePoll,
				Obs:              obs,
				Log:              log,
			}), nil
		},
		newAPI: func(p *params.Params, tok tokenizer, eng shared.Engine, obs shared.RequestObserver, log *slog.Logger) chatAPI {
			return api.New(api.Config{Params: p, Tok: tok, Engine: eng, Obs: obs, Log: log})
		},
	}
}

// ---- command line

type options struct {
	listen       string // the llm service
	adminListen  string // the admin and metrics services; the same address as listen means one listener for all three
	deviceSocket string
	modelID      string
	modelPath    string
	vocab        string
	prefillChunk int
	reserveCap   int
	formWindow   time.Duration
	logLevel     slog.Level
}

// parseOptions reads the flags; the error is flag.ErrHelp for -h, otherwise the message has been written to out already.
func parseOptions(args []string, out io.Writer) (*options, error) {
	o := &options{}
	fs := flag.NewFlagSet("f2ref-server", flag.ContinueOnError)
	fs.SetOutput(out)
	level := fs.String("log-level", "info", "log level: debug, info, warn or error")
	fs.StringVar(&o.listen, "listen", "", "ADDR:PORT of the chat completion API (llm)")
	fs.StringVar(&o.adminListen, "admin-listen", "", "ADDR:PORT of the admin API and /metrics (the same as --listen: one listener)")
	fs.StringVar(&o.deviceSocket, "device-socket", "", "the gRPC socket of the SimAccel device")
	fs.StringVar(&o.modelID, "model-id", "", "the served model, as the request names it (family-version)")
	fs.StringVar(&o.modelPath, "model-path", "", "the weights directory of the model")
	fs.StringVar(&o.vocab, "vocab", "", "simtok-v0.merges (default: ../share/ of the executable, else "+defaultVocab+")")
	fs.IntVar(&o.prefillChunk, "prefill-chunk", 2048, "prompt tokens of one request in one Step")
	fs.IntVar(&o.reserveCap, "reserve-cap", 0, "the most KV blocks kept in reserve (0: a quarter of the device's blocks)")
	fs.DurationVar(&o.formWindow, "form-window", 5*time.Millisecond, "how long a batch waits for more requests when the engine wakes up idle")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	var errs []string
	if fs.NArg() > 0 {
		errs = append(errs, fmt.Sprintf("unexpected argument %q", fs.Arg(0)))
	}
	for _, r := range []struct{ name, v string }{{"listen", o.listen}, {"admin-listen", o.adminListen}, {"device-socket", o.deviceSocket},
		{"model-id", o.modelID}, {"model-path", o.modelPath}} {
		if r.v == "" {
			errs = append(errs, "--"+r.name+" is required")
		}
	}
	if o.prefillChunk < 1 || o.prefillChunk > 8192 {
		errs = append(errs, "--prefill-chunk must be between 1 and 8192")
	}
	if o.reserveCap < 0 {
		errs = append(errs, "--reserve-cap must not be negative")
	}
	if o.formWindow < 0 {
		errs = append(errs, "--form-window must not be negative")
	}
	var err error
	if o.logLevel, err = ops.ParseLevel(*level); err != nil {
		errs = append(errs, "--log-level: "+err.Error())
	}
	if len(errs) > 0 {
		for _, e := range errs {
			fmt.Fprintln(out, "f2ref-server:", e)
		}
		fs.Usage()
		return nil, errors.New("bad command line")
	}
	if o.vocab == "" {
		o.vocab = vocabDefault()
	}
	return o, nil
}

// vocabDefault is share/simtok-v0.merges next to the lib/ and bin/ of the executable (the layout of .idd-build/), else the shared
// component of the nodes.
func vocabDefault() string {
	if exe, err := os.Executable(); err == nil {
		p := filepath.Join(filepath.Dir(exe), "..", "share", "simtok-v0.merges")
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return defaultVocab
}

// checkPort refuses an address whose port the task reserves (deploy.md Section 5).
func checkPort(addr string, reserved []int) error {
	_, ps, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("listen address %q: %w", addr, err)
	}
	port, err := strconv.Atoi(ps)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("listen address %q: bad port", addr)
	}
	for _, r := range reserved {
		if port == r {
			return fmt.Errorf("listen address %q: port %d is reserved", addr, port)
		}
	}
	return nil
}

// ---- the process

// run is the whole process after the signal channel exists; it returns the exit code.
func run(args []string, sigCh <-chan os.Signal, d deps, lim limits, logOut io.Writer) int {
	o, err := parseOptions(args, logOut)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	log := ops.NewLoggerTo(logOut, serviceName, os.Getenv("IDD_NODE"), o.logLevel)
	p, err := params.Load(f2ref.ParamsJSON)
	if err != nil {
		log.Error("the task parameters are unusable", "error", err.Error())
		return 1
	}
	if o.modelID != p.Model.ID {
		log.Error("the model to serve is not the model of the task", "model_id", o.modelID, "task_model", p.Model.ID)
		return 1
	}
	for _, a := range []string{o.listen, o.adminListen} {
		if err := checkPort(a, p.Reserved.Ports); err != nil {
			log.Error("bad listen address", "error", err.Error())
			return 1
		}
	}
	tok, err := d.loadTokenizer(o.vocab)
	if err != nil {
		log.Error("loading the tokenizer failed", "vocab", o.vocab, "error", err.Error())
		return 1
	}
	metrics := ops.NewMetrics(p)
	eng, err := d.newEngine(o, lim, tok, metrics, log)
	if err != nil {
		log.Error("creating the engine failed", "device_socket", o.deviceSocket, "error", err.Error())
		return 1
	}
	chat := d.newAPI(p, tok, eng, metrics, log)
	admin := ops.NewAdmin(p, eng, metrics, func() bool { return eng.Loaded() && !chat.ShuttingDown() }, log)

	// Both listeners open before the engine starts; the kernel accepts connections from here on, Serve answers them.
	llmLn, err := net.Listen("tcp", o.listen)
	if err != nil {
		log.Error("listen failed", "addr", o.listen, "error", err.Error())
		return 1
	}
	oneListener := o.adminListen == o.listen
	var adminLn net.Listener
	if !oneListener {
		if adminLn, err = net.Listen("tcp", o.adminListen); err != nil {
			log.Error("listen failed", "addr", o.adminListen, "error", err.Error())
			llmLn.Close()
			return 1
		}
	}
	httpLog := slog.NewLogLogger(log.Handler(), slog.LevelWarn)
	newServer := func(h http.Handler) *http.Server {
		// No WriteTimeout and no IdleTimeout: a stream lives as long as its generation, and the load generators keep connections.
		return &http.Server{Handler: h, ReadHeaderTimeout: lim.readHeader, ErrorLog: httpLog}
	}
	var servers []*http.Server
	serveErr := make(chan error, 2)
	serve := func(s *http.Server, ln net.Listener) {
		servers = append(servers, s)
		go func() {
			if err := s.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
				serveErr <- err
			}
		}()
	}
	if oneListener {
		serve(newServer(sharedHandler(chatPath, chat.Handler(), admin.Handler())), llmLn)
	} else {
		serve(newServer(chat.Handler()), llmLn)
		serve(newServer(admin.Handler()), adminLn)
	}
	log.Info("listening", "llm", o.listen, "admin", o.adminListen, "metrics", o.adminListen, "device_socket", o.deviceSocket,
		"model", o.modelID, "model_path", o.modelPath)

	eng.Start()

	select {
	case sig := <-sigCh:
		log.Info("signal received; draining", "signal", sig.String(), "in_flight", chat.InFlight())
	case err := <-serveErr:
		log.Error("a listener failed", "error", err.Error())
		shutdownServers(servers, lim.httpClose)
		return 1
	}
	drain(log, chat, eng, servers, lim)
	log.Info("exit", "code", 0)
	return 0
}

// sharedHandler serves the chat completion path with the API and everything else with the admin handler: one listener for all three
// services.
func sharedHandler(path string, apiH, adminH http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == path {
			apiH.ServeHTTP(w, r)
			return
		}
		adminH.ServeHTTP(w, r)
	})
}

// drain is the shutdown after SIGTERM or SIGINT: no new chat request is accepted and /readyz stops answering 200 (BeginShutdown), the
// requests that were accepted finish, then the engine releases the device, then the listeners close. The exit code is 0 whatever
// happened on the way: a request that cannot finish within the limit is the engine's trouble, not a reason to die with a signal.
func drain(log *slog.Logger, chat chatAPI, eng shared.Engine, servers []*http.Server, lim limits) {
	chat.BeginShutdown()
	t0 := time.Now()
	// The first look comes after one poll interval: a request that passed the shutdown check just before BeginShutdown and has not
	// been counted yet is then counted, and the engine is not closed under it.
	for {
		time.Sleep(lim.drainPoll)
		n := chat.InFlight()
		if n == 0 {
			break
		}
		if time.Since(t0) >= lim.drainMax {
			log.Warn("requests are still in flight at the end of the drain", "in_flight", n, "waited_ms", time.Since(t0).Milliseconds())
			break
		}
	}
	log.Info("drained", "waited_ms", time.Since(t0).Milliseconds())

	ctx, cancel := context.WithTimeout(context.Background(), lim.engineClose)
	if err := eng.Close(ctx); err != nil {
		log.Warn("closing the engine failed", "error", err.Error())
	}
	cancel()

	shutdownServers(servers, lim.httpClose)
}

// shutdownServers closes the listeners and the idle connections, and the connections that have not finished after the budget.
func shutdownServers(servers []*http.Server, budget time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	var wg sync.WaitGroup
	for _, s := range servers {
		wg.Add(1)
		go func(s *http.Server) {
			defer wg.Done()
			if err := s.Shutdown(ctx); err != nil {
				s.Close()
			}
		}(s)
	}
	wg.Wait()
}
