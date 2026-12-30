// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command f2ref-gateway is the front of the F2 Go reference: the chat completion API (llm) and the admin API with /metrics (admin,
// metrics) for the whole deployment. It has no device of its own; the workers (f2ref-worker), one for each device, generate the tokens.
//
// Its addresses open before any worker is there, so a request that arrives while the model loads gets its 503, and the deployment tool
// finds the addresses open. A SIGTERM or SIGINT lets the requests in flight finish and ends the process with code 0.
//
// The workers and the tenants come in the environment (F2REF_WORKERS, F2REF_TENANTS: JSON lists), because every process of the node can
// read a command line, and the tenants have secret keys.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"f2ref"
	"f2ref/internal/api"
	"f2ref/internal/fleet"
	"f2ref/internal/ops"
	"f2ref/internal/params"
	"f2ref/internal/process"
	"f2ref/internal/simtok"
	"f2ref/internal/tenant"
)

func main() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT) // first: a SIGTERM during start-up is kept, not fatal
	os.Exit(run(os.Args[1:], sigCh, loadTokenizer, process.DefaultLimits, os.Stderr))
}

// loadTokenizer loads the tokenizer of the task. It is never closed: the process ends right after the last request.
func loadTokenizer(vocab string) (api.Tokenizer, error) { return simtok.Load(vocab) }

// run is the command after the signal channel exists; it returns the exit code.
func run(args []string, sigCh <-chan os.Signal, load func(vocab string) (api.Tokenizer, error), lim process.Limits, logOut io.Writer) int {
	o, err := parseOptions(args, logOut)
	switch {
	case errors.Is(err, flag.ErrHelp):
		return 0
	case err != nil:
		return 2
	}
	log := ops.NewLogger(logOut, "gateway", os.Getenv("IDD_NODE"), o.logLevel)
	app, err := build(o, load, log)
	if err != nil {
		log.Error("the gateway cannot start", "error", err.Error())
		return 1
	}
	return process.Run(app, sigCh, lim, log)
}

type options struct {
	listen      string
	adminListen string
	modelID     string
	vocab       string
	logLevel    slog.Level
}

// parseOptions reads the flags; the error is flag.ErrHelp for -h, otherwise the message has been written to out already.
func parseOptions(args []string, out io.Writer) (*options, error) {
	o := &options{}
	fs := flag.NewFlagSet("f2ref-gateway", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&o.listen, "listen", "", "ADDR:PORT of the chat completion API (llm); required")
	fs.StringVar(&o.adminListen, "admin-listen", "", "ADDR:PORT of the admin API and /metrics; required")
	fs.StringVar(&o.modelID, "model-id", "", "the served model, as the request names it (family-version); required")
	fs.StringVar(&o.vocab, "vocab", process.Vocab(), "the tokenizer vocabulary")
	fs.TextVar(&o.logLevel, "log-level", slog.LevelInfo, "debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 || o.listen == "" || o.adminListen == "" || o.modelID == "" {
		fmt.Fprintln(out, "f2ref-gateway: a required option is missing or there is an argument that is not an option")
		fs.Usage()
		return nil, errors.New("bad command line")
	}
	return o, nil
}

// build puts the gateway together.
func build(o *options, load func(vocab string) (api.Tokenizer, error), log *slog.Logger) (process.App, error) {
	var none process.App
	p, err := params.Load(f2ref.ParamsJSON)
	if err != nil {
		return none, err
	}
	if o.modelID != p.Model.ID {
		return none, fmt.Errorf("the model to serve is %q, the task has %q", o.modelID, p.Model.ID)
	}
	for _, addr := range []string{o.listen, o.adminListen} {
		if err := process.CheckAddr(addr, p.Reserved.Ports); err != nil {
			return none, err
		}
	}
	var workers []fleet.Worker
	if err := fromEnv("F2REF_WORKERS", &workers); err != nil {
		return none, err
	}
	var tenants []tenant.Tenant
	if err := fromEnv("F2REF_TENANTS", &tenants); err != nil {
		return none, err
	}
	directory, err := tenant.NewDirectory(tenants)
	if err != nil {
		return none, err
	}
	replicas, err := fleet.New(fleet.Config{Workers: workers, Model: o.modelID, Log: log})
	if err != nil {
		return none, err
	}
	tok, err := load(o.vocab)
	if err != nil {
		return none, fmt.Errorf("loading the tokenizer from %s: %w", o.vocab, err)
	}
	metrics := ops.NewMetrics(p)
	chat := api.New(api.Config{Params: p, Auth: directory, Tok: tok, Engine: replicas, Obs: metrics, Log: log})
	admin := ops.NewAdmin(p, replicas, metrics, func() bool { return replicas.Loaded() && !chat.ShuttingDown() }, log)
	return process.App{
		Sites: []process.Site{{Addr: o.listen, Handler: chat.Handler()}, {Addr: o.adminListen, Handler: admin.Handler()}},
		Start: replicas.Start,
		Leave: func() {
			chat.BeginShutdown()
			replicas.Settle()
		},
		Done:  func() bool { return chat.InFlight() == 0 },
		Close: replicas.Close,
	}, nil
}

// fromEnv reads the JSON value of an environment variable. The error does not quote the value: it may contain keys.
func fromEnv(name string, into any) error {
	if err := json.Unmarshal([]byte(os.Getenv(name)), into); err != nil {
		return fmt.Errorf("the environment variable %s is missing or is not the JSON list it should be", name)
	}
	return nil
}
