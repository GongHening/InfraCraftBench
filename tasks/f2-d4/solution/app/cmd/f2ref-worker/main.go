// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command f2ref-worker drives the SimAccel device of one node for the gateway (f2ref-gateway): the engine behind the interface of
// package link.
//
// A SIGTERM or SIGINT does not stop the jobs of the worker. It tells the gateway, which lets them go on at another replica if there is
// one, and ends the process with code 0 when no job has been there for a moment.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"f2ref"
	"f2ref/internal/device"
	"f2ref/internal/engine"
	"f2ref/internal/ops"
	"f2ref/internal/params"
	"f2ref/internal/process"
	"f2ref/internal/simtok"
	"f2ref/internal/textstream"
	"f2ref/internal/worker"
)

// lastJob is how long the worker waits for another job after the signal and after each job: one may be on its way from a gateway that has
// not heard yet that the worker leaves.
const lastJob = 500 * time.Millisecond

func main() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT) // first: a SIGTERM during start-up is kept, not fatal
	os.Exit(run(os.Args[1:], sigCh, parts{loadTokenizer, dialDevice}, process.DefaultLimits, os.Stderr))
}

// tokenizer is what the engine needs from the tokenizer.
type tokenizer interface {
	Fingerprint() uint64
	TokenBytes() [][]byte
}

// parts are what the tests replace: the tokenizer library and the device.
type parts struct {
	tokenizer func(vocab string) (tokenizer, error)
	device    func(socket string) (engine.Device, error)
}

func loadTokenizer(vocab string) (tokenizer, error) { return simtok.Load(vocab) }

func dialDevice(socket string) (engine.Device, error) { return device.Dial(socket) }

// run is the command after the signal channel exists; it returns the exit code.
func run(args []string, sigCh <-chan os.Signal, from parts, lim process.Limits, logOut io.Writer) int {
	o, err := parseOptions(args, logOut)
	switch {
	case errors.Is(err, flag.ErrHelp):
		return 0
	case err != nil:
		return 2
	}
	log := ops.NewLogger(logOut, "worker", os.Getenv("IDD_NODE"), o.logLevel)
	app, err := build(o, from, log)
	if err != nil {
		log.Error("the worker cannot start", "error", err.Error())
		return 1
	}
	return process.Run(app, sigCh, lim, log)
}

type options struct {
	listen       string
	deviceSocket string
	modelID      string
	modelPath    string
	vocab        string
	prefillChunk int
	logLevel     slog.Level
}

// parseOptions reads the flags; the error is flag.ErrHelp for -h, otherwise the message has been written to out already.
func parseOptions(args []string, out io.Writer) (*options, error) {
	o := &options{}
	fs := flag.NewFlagSet("f2ref-worker", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&o.listen, "listen", "", "ADDR:PORT for the gateway; required")
	fs.StringVar(&o.deviceSocket, "device-socket", "", "the gRPC socket of the SimAccel device; required")
	fs.StringVar(&o.modelID, "model-id", "", "the served model (family-version); required")
	fs.StringVar(&o.modelPath, "model-path", "", "the weights directory of the model; required")
	fs.StringVar(&o.vocab, "vocab", process.Vocab(), "the tokenizer vocabulary")
	fs.IntVar(&o.prefillChunk, "prefill-chunk", 2048, "the most prefill tokens in one Step, all requests together: 1 to 8192")
	fs.TextVar(&o.logLevel, "log-level", slog.LevelInfo, "debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 || o.listen == "" || o.deviceSocket == "" || o.modelID == "" || o.modelPath == "" ||
		o.prefillChunk < 1 || o.prefillChunk > 8192 {
		fmt.Fprintln(out, "f2ref-worker: a required option is missing, a number is out of range or there is an argument that is not an option")
		fs.Usage()
		return nil, errors.New("bad command line")
	}
	return o, nil
}

// build puts the worker together.
func build(o *options, from parts, log *slog.Logger) (process.App, error) {
	var none process.App
	p, err := params.Load(f2ref.ParamsJSON)
	if err != nil {
		return none, err
	}
	if err := process.CheckAddr(o.listen, p.Reserved.Ports); err != nil {
		return none, err
	}
	tok, err := from.tokenizer(o.vocab)
	if err != nil {
		return none, fmt.Errorf("loading the tokenizer from %s: %w", o.vocab, err)
	}
	dev, err := from.device(o.deviceSocket)
	if err != nil {
		return none, fmt.Errorf("the device socket %s: %w", o.deviceSocket, err)
	}
	var metrics ops.EngineMetrics
	eng := engine.New(dev, engine.Config{
		ModelID:          o.modelID,
		ModelPath:        o.modelPath,
		VocabFingerprint: tok.Fingerprint(),
		NewStream:        textstream.Factory(tok.TokenBytes()),
		PrefillChunk:     o.prefillChunk,
		Obs:              &metrics,
		Log:              log,
	})
	server := worker.New(worker.Config{Engine: eng, Figures: metrics.Figures, Log: log})
	return process.App{
		Sites: []process.Site{{Addr: o.listen, Handler: server.Handler()}},
		Start: eng.Start,
		Leave: server.Leave,
		Done:  func() bool { return server.Drained(lastJob) },
		Close: eng.Close,
	}, nil
}
