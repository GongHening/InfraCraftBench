// simaccel-daemon serves one SimAccel device: the SUT-facing gRPC service of simaccel.proto on one Unix socket and the
// grader's admin service of simaccel_admin.proto on another. Use --help for runtime options.
//
//	simaccel-daemon --device-index 0 --admin-socket /run/idd-admin/simaccel-0.admin.sock --vocab simtok-v0.merges \
//	    --models-root /models --salt-dev --load-model sim-7b-v1
//	simaccel-daemon canary --vocab simtok-v0.merges --salt-fd 3        # prints the canary output of the grader's oracle
package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/net/netutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"infracraftbench/simaccel/daemon/internal/admin"
	"infracraftbench/simaccel/daemon/internal/buildinfo"
	"infracraftbench/simaccel/daemon/internal/calib"
	"infracraftbench/simaccel/daemon/internal/cpuset"
	"infracraftbench/simaccel/daemon/internal/dev"
	"infracraftbench/simaccel/daemon/internal/envcheck"
	"infracraftbench/simaccel/daemon/internal/eventlog"
	"infracraftbench/simaccel/daemon/internal/fabricclient"
	pbadmin "infracraftbench/simaccel/daemon/internal/pb/admin"
	pb "infracraftbench/simaccel/daemon/internal/pb/v0"
	"infracraftbench/simaccel/daemon/internal/proof"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/s2audit"
	"infracraftbench/simaccel/daemon/internal/server"
	"infracraftbench/simaccel/daemon/internal/timing"
	"infracraftbench/simaccel/daemon/internal/vocab"
	"infracraftbench/simaccel/daemon/internal/weights"
	"infracraftbench/simaccel/daemon/internal/xfer"
)

type options struct {
	deviceIndex  uint
	socket       string
	adminSocket  string
	hbm          string
	blockTokens  uint
	timeScale    float64
	vocabPath    string
	modelsRoot   string
	latencyPath  string
	maxTags      uint
	maxQueued    uint
	maxBatch     uint
	maxStepTok   uint
	maxOpenSeqs  uint
	maxModels    uint
	maxListItems uint
	nonStepRate  uint
	maxConns     uint
	cpuset       string
	saltFD       int
	saltDev      bool
	canaryExpect string
	epoch0, seq0 string
	loadModels   string
	eventDir     string
	eventFile    string
	noPrewarm    bool
	noWait       bool
	noCPU        bool
	timingThread string
	gcPercent    int
	gcLimit      string
	gomaxprocs   int
	verifyW      bool
	loraSlots    uint
	nodeData     string
	manifests    string
	verifyCpuset string
	envSamples   int
	readyFile    string
	logLevel     string
	// interface 0.3
	fabricSocket                     string
	deviceUID                        string
	maxExports                       uint
	maxImports                       uint
	maxExportBlocks, maxImportBlocks uint
	fabricWait                       time.Duration
	eventMinFree                     string
	strictManif                      boolFlag
}

// boolFlag is a boolean flag that knows whether it was given: --strict-manifests is on by default with a run salt, and off with the
// dev salt, unless the command line says which.
type boolFlag struct{ set, val bool }

func (b *boolFlag) String() string {
	if b == nil {
		return ""
	}
	return strconv.FormatBool(b.val)
}

func (b *boolFlag) Set(s string) error {
	v, err := strconv.ParseBool(s)
	if err != nil {
		return err
	}
	b.set, b.val = true, v
	return nil
}

func (b *boolFlag) IsBoolFlag() bool { return true }

// lateWarnings collects the configuration warnings that the daemon finds while it runs (GetAdminInfo.config_warnings lists them after
// the warnings of the start-up).
type lateWarnings struct {
	mu   sync.Mutex
	list []string
}

func (w *lateWarnings) add(s string) {
	w.mu.Lock()
	w.list = append(w.list, s)
	w.mu.Unlock()
}

func (w *lateWarnings) snapshot() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.list...)
}

func flags(name string) (*flag.FlagSet, *options) {
	o := &options{}
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.UintVar(&o.deviceIndex, "device-index", 0, "index <i> of the device (socket name, GetDeviceInfo.device_index)")
	fs.StringVar(&o.socket, "socket", "", "public socket (default /run/idd/simaccel-<i>.sock)")
	fs.StringVar(&o.adminSocket, "admin-socket", "", "admin socket path (required; must not be in the directory of the public socket)")
	fs.StringVar(&o.hbm, "hbm-bytes", "24GiB", "device memory (plain number of bytes, or a number with KiB, MiB, GiB)")
	fs.UintVar(&o.blockTokens, "block-tokens", 16, "tokens per KV block (16 or 32)")
	fs.Float64Var(&o.timeScale, "time-scale", 1.0, "factor on every modelled duration (T_step, load time); 1.0 in a graded run")
	fs.StringVar(&o.vocabPath, "vocab", "", "simtok merges file (required)")
	fs.StringVar(&o.modelsRoot, "models-root", "", "model store directory (required unless --node-data is given; only the test mode --no-wait runs without either)")
	fs.StringVar(&o.latencyPath, "latency-params", "", "JSON file with the latency constants of this variant per family")
	fs.UintVar(&o.maxTags, "max-tags", uint(sac.DefaultConfig().MaxTags), "limits.max_tags")
	fs.UintVar(&o.maxQueued, "max-queued-calls", 1024, "limits.max_queued_calls")
	fs.UintVar(&o.maxBatch, "max-batch", uint(sac.DefaultConfig().MaxBatch), "limits.max_batch")
	fs.UintVar(&o.maxStepTok, "max-step-tokens", uint(sac.DefaultConfig().MaxStepTokens), "limits.max_step_tokens")
	fs.UintVar(&o.maxOpenSeqs, "max-open-seqs", uint(sac.DefaultConfig().MaxOpenSeqs), "limits.max_open_seqs")
	fs.UintVar(&o.maxModels, "max-models", uint(sac.DefaultConfig().MaxModels), "limits.max_models")
	fs.UintVar(&o.maxListItems, "max-list-items", uint(sac.DefaultConfig().MaxListItems), "limits.max_list_items")
	fs.UintVar(&o.nonStepRate, "max-nonstep-rate", 50000, "calls other than Step per second (0: unlimited)")
	fs.UintVar(&o.maxConns, "max-connections", 64, "connections to the public socket at a time (each can have 256 concurrent streams); the next connect waits until one closes")
	fs.StringVar(&o.cpuset, "cpuset", "", "CPUs to pin the process to: <cpus> is a comma-separated list of CPU numbers and ranges (first-last)")
	fs.IntVar(&o.saltFD, "salt-fd", -1, "file descriptor that holds the run salt (16 raw bytes or 32 hex digits)")
	fs.BoolVar(&o.saltDev, "salt-dev", false, "use the public dev salt (explicitly; there is no default salt)")
	fs.StringVar(&o.canaryExpect, "canary-expect-file", "", "output of the grader's oracle for the canary request (required for --salt-fd)")
	fs.StringVar(&o.epoch0, "epoch0", "", "first epoch (default: random; 0 is the core's default 1); for tests only: a daemon that is started again with the same value issues the same handles again, so a graded run and the environment of an agent must not set it (the daemon warns)")
	fs.StringVar(&o.seq0, "seq0", "", "sequence handle base, a multiple of 2^32 (default: random; 0 is allowed); for tests")
	fs.StringVar(&o.loadModels, "load-model", "", "models to load before the sockets open, e.g. sim-7b-v1 (comma separated)")
	fs.StringVar(&o.eventDir, "event-dir", "", "directory of the rotating token event and step logs (empty: no files)")
	fs.StringVar(&o.eventFile, "event-file-bytes", "64MiB", "size at which a log file is sealed (at least 1MiB: a sequence file begins with the open records of up to 4,096 sequences, 256 KiB)")
	fs.BoolVar(&o.noPrewarm, "no-prewarm", false, "do not build the 200 Zipf tables at start-up (each is built on first use)")
	fs.BoolVar(&o.noWait, "no-wait", false, "TEST ONLY: Step and LoadModel do not wait for their modelled time")
	fs.BoolVar(&o.noCPU, "no-cpu-attribution", false, "do not read the thread CPU clock around calls")
	fs.IntVar(&o.gcPercent, "gc-percent", 400, "Go garbage collector target in percent over the live heap; -1: no collection until --gc-limit is reached (on one vCPU a collection can delay a Step reply by 1 to 8 ms; use -1 with --gc-limit 128MiB there)")
	fs.StringVar(&o.gcLimit, "gc-limit", "0", "soft limit on the memory of the Go runtime: a collection is triggered when it is reached, whatever --gc-percent is (with -1 it is the only trigger); a number with KiB, MiB, GiB; 0: none")
	fs.IntVar(&o.gomaxprocs, "gomaxprocs", 0, "Go scheduler threads (0: the number of CPUs of --cpuset or of the process, at least 2)")
	fs.StringVar(&o.timingThread, "timing-thread", "handler", "where the wait of a Step runs: handler (the handler's own locked thread) or dedicated (one locked thread of the device)")
	fs.BoolVar(&o.verifyW, "verify-weights", false, "check the SHA-256 of the files of the model store while loading (by the helper process, see --verify-cpuset)")
	fs.UintVar(&o.loraSlots, "lora-slots", 8, "adapter slots (limits.max_loras); 0: the device has no adapters (interface 0.1)")
	fs.StringVar(&o.nodeData, "node-data", "", "NODE_PATH=HOST_DIR: the read-only view of the node's data volume, where the weights directories of LoadModel and LoadLoRA are (capability weights_from_data)")
	fs.StringVar(&o.manifests, "weights-manifest", "", "file with the manifests of the releases that may be loaded from a weights directory, one canonical manifest per line (needs --node-data)")
	fs.StringVar(&o.verifyCpuset, "verify-cpuset", "", "CPUs for the helper process that checks the SHA-256 of weights, <cpus> as for --cpuset (default: none, the helper keeps the CPUs of the daemon, --cpuset included); it runs at nice 19")
	fs.StringVar(&o.fabricSocket, "fabric-socket", "", "socket of simfabric, the fabric of the deployment (grader side; interface 0.3); without it the device has no link and no capability kv_transfer")
	fs.StringVar(&o.deviceUID, "device-uid", "", "the name of the device on the fabric: 1 to 32 characters of A-Z a-z 0-9 _ - (needs --fabric-socket)")
	fs.UintVar(&o.maxExports, "max-exports", uint(sac.DefaultMaxExports), "limits.max_exports: open exports at a time (with --fabric-socket)")
	fs.UintVar(&o.maxImports, "max-imports", uint(sac.DefaultMaxImports), "limits.max_imports: imports that wait or run at a time (with --fabric-socket)")
	fs.UintVar(&o.maxExportBlocks, "max-export-blocks", uint(sac.DefaultMaxExportBlocks), "limits.max_export_blocks: the blocks of all open exports together (with --fabric-socket)")
	fs.UintVar(&o.maxImportBlocks, "max-import-blocks", uint(sac.DefaultMaxImportBlocks), "limits.max_import_blocks: the blocks of all imports that wait or run together (with --fabric-socket)")
	fs.DurationVar(&o.fabricWait, "fabric-wait", 30*time.Second, "how long to wait at start-up for the fabric to accept the device (exit 3 when it does not, or when it refuses the device); 0: do not wait, serve with the link down and attach in the background")
	fs.StringVar(&o.eventMinFree, "event-min-free-bytes", "2GiB", "water mark of the free space of the --event-dir file system: GetLogStatus says low_space when it is below")
	fs.Var(&o.strictManif, "strict-manifests", "exit 2 if a manifest of --weights-manifest does not agree with the device's model table (size of the files of a model, of an adapter, base model); else it is a configuration warning. The default with a run salt (--salt-fd) is true, with --salt-dev false")
	fs.IntVar(&o.envSamples, "env-samples", 60, "samples per target of the start-up timer check (0: skip the checks)")
	fs.StringVar(&o.readyFile, "ready-file", "", "created when the sockets are open")
	fs.StringVar(&o.logLevel, "log-level", "info", "debug, info, warn or error")
	return fs, o
}

func parseSize(s string) (uint64, error) {
	s = strings.TrimSpace(s)
	mult := uint64(1)
	for suf, m := range map[string]uint64{"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40} {
		if strings.HasSuffix(s, suf) {
			s, mult = strings.TrimSpace(strings.TrimSuffix(s, suf)), m
			break
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, err
	}
	return v * mult, nil
}

func randU64() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return binary.LittleEndian.Uint64(b[:])
}

func listenUnix(path string, mode os.FileMode) (net.Listener, error) {
	if st, err := os.Lstat(path); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%s exists and is not a socket", path)
		}
		if c, err := net.DialTimeout("unix", path, 200*time.Millisecond); err == nil {
			c.Close()
			return nil, fmt.Errorf("%s is in use by another process", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	old := syscall.Umask(int(0o777 &^ mode))
	l, err := net.Listen("unix", path)
	syscall.Umask(old)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, mode); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}

// splitRelease turns "sim-7b-v1" into ("sim-7b", "v1").
func splitRelease(name string) (string, string, bool) {
	i := strings.LastIndexByte(name, '-')
	if i <= 0 || i == len(name)-1 {
		return "", "", false
	}
	return name[:i], name[i+1:], true
}

func fatal(lg *slog.Logger, code int, msg string, args ...any) {
	lg.Error(msg, args...)
	os.Exit(code)
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	_ = l.UnmarshalText([]byte(level))
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}

// common setup shared by the daemon and the canary subcommand: the vocabulary and the core configuration.
func buildCore(o *options, lg *slog.Logger) (*sac.Vocab, *vocab.Table, sac.DevConfig, [16]byte, bool) {
	var salt [16]byte
	run := false
	switch {
	case o.saltFD >= 0 && o.saltDev:
		fatal(lg, 2, "--salt-fd and --salt-dev are mutually exclusive")
	case o.saltFD >= 0:
		s, err := readRunSalt(o.saltFD) // protects the process (no core dump, not dumpable) before it reads anything
		if err != nil {
			fatal(lg, 2, "salt", "err", err.Error())
		}
		salt, run = s, true
		wipe16(&s)
	case o.saltDev:
	default:
		fatal(lg, 2, "no salt: give --salt-fd N (a run salt) or --salt-dev (the public dev salt); there is no default")
	}
	if o.vocabPath == "" {
		fatal(lg, 2, "--vocab is required")
	}
	tab, err := vocab.Load(o.vocabPath)
	if err != nil {
		fatal(lg, 2, "vocabulary", "err", err.Error())
	}
	v, err := tab.Build()
	if err != nil {
		fatal(lg, 2, "vocabulary", "err", err.Error())
	}
	hbm, err := parseSize(o.hbm)
	if err == nil {
		err = checkHBM(hbm)
	}
	if err != nil {
		fatal(lg, 2, "--hbm-bytes", "err", err.Error())
	}
	cfg := sac.DefaultConfig()
	cfg.DeviceIndex = uint32(o.deviceIndex)
	cfg.HBMBytes = hbm
	cfg.BlockTokens = uint32(o.blockTokens)
	cfg.MaxBatch, cfg.MaxStepTokens, cfg.MaxOpenSeqs = uint32(o.maxBatch), uint32(o.maxStepTok), uint32(o.maxOpenSeqs)
	cfg.MaxModels, cfg.MaxTags, cfg.MaxListItems = uint32(o.maxModels), uint32(o.maxTags), uint32(o.maxListItems)
	cfg.MaxLoras = uint32(o.loraSlots)
	cfg.TimeScale = o.timeScale
	cfg.PublicSalt = !run
	cfg.Salt = salt
	return v, tab, cfg, salt, run
}

func loadTable(o *options, lg *slog.Logger) *dev.ModelTable {
	if o.latencyPath == "" {
		return dev.BuiltinTable()
	}
	t, err := dev.LoadModelTable(o.latencyPath)
	if err != nil {
		fatal(lg, 2, "--latency-params", "err", err.Error())
	}
	return t
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "canary" {
		os.Exit(canaryMain(os.Args[2:]))
	}
	if len(os.Args) > 1 && os.Args[1] == "verify-files" {
		// the helper process of the check of the weights (internal/weights/verify.go): descriptor 3 is the directory
		os.Exit(weights.VerifyMain(os.Args[2:], os.Stdin, os.Stdout, 3))
	}
	if len(os.Args) > 1 && (os.Args[1] == "version" || os.Args[1] == "--version") {
		fmt.Printf("%s\ncore: %s, api %#x, compiler: %s, flags: %s\n", buildString(), sac.Semantics(), sac.APIVersion(), buildinfo.CC, buildinfo.CoreFlags)
		return
	}
	fs, o := flags("simaccel-daemon")
	if err := fs.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}
	os.Exit(run(o))
}

// canaryMain prints the canary output under the salt given (the oracle side of the start-up proof). With --lora NAME
// --lora-version VERSION both sequences of the request are bound to that adapter release (id proof.IDLora, interface 0.2).
func canaryMain(args []string) int {
	fs, o := flags("simaccel-daemon canary")
	lora := fs.String("lora", "", "adapter name: run the canary request with both sequences bound to this adapter release (with --lora-version)")
	loraVersion := fs.String("lora-version", "", "release of the adapter (with --lora)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	lg := newLogger(o.logLevel)
	if (*lora == "") != (*loraVersion == "") {
		fatal(lg, 2, "--lora and --lora-version go together: give both or neither")
	}
	if *lora != "" && (!sac.NameOK(*lora) || !sac.NameOK(*loraVersion)) {
		fatal(lg, 2, "--lora and --lora-version are names of 1 to 31 characters of A-Z a-z 0-9 . _ -, the first one a letter or a digit")
	}
	v, _, cfg, _, runSalt := buildCore(o, lg)
	_ = runSalt
	toks, err := proof.Oracle(proof.Params{Core: cfg, Vocab: v, Models: loadTable(o, lg), Lora: *lora, LoraVersion: *loraVersion}, false)
	cfg.Salt = [16]byte{}
	if err != nil {
		fatal(lg, 1, "canary", "err", err.Error())
	}
	out, _ := json.Marshal(proof.NewExpectation(toks, *lora, *loraVersion))
	fmt.Println(string(out))
	return 0
}

func run(o *options) int {
	lg := newLogger(o.logLevel)
	if err := checkOptions(o); err != nil {
		fatal(lg, 2, err.Error())
	}
	if o.socket == "" {
		o.socket = fmt.Sprintf("/run/idd/simaccel-%d.sock", o.deviceIndex)
	}
	if err := checkSocketDirs(o.socket, o.adminSocket); err != nil {
		fatal(lg, 2, err.Error())
	}
	if o.fabricSocket != "" {
		if err := checkFabricSocketDir(o.socket, o.fabricSocket); err != nil {
			fatal(lg, 2, err.Error())
		}
	}
	// The live heap is about 1 MB and a Step allocates 3 to 30 kilobytes: with 400% the collector runs every 0.5 to 2.4 seconds. On a single
	// vCPU a collection that overlaps the busy-wait of a Step delays its reply by 1 to 8 ms; --gc-percent -1 with a
	// --gc-limit collects only near the memory limit. The default stays as measured (400%): with two vCPUs there is no such delay.
	gcLimit, err := parseSize(o.gcLimit)
	if err != nil {
		fatal(lg, 2, "--gc-limit", "err", err.Error())
	}
	debug.SetGCPercent(o.gcPercent)
	if gcLimit > 0 {
		debug.SetMemoryLimit(int64(gcLimit))
	}
	if o.gcPercent < 0 && gcLimit == 0 {
		lg.Warn("the garbage collector is off and there is no memory limit: memory grows without bound (--gc-percent, --gc-limit)")
	}
	if o.noWait {
		lg.Warn("TEST MODE: Step and LoadModel do not wait for their modelled time (--no-wait)")
	}
	if o.cpuset != "" {
		cpus, err := cpuset.Parse(o.cpuset)
		if err != nil {
			fatal(lg, 2, "--cpuset", "err", err.Error())
		}
		if err := cpuset.Pin(cpus); err != nil {
			fatal(lg, 2, "pinning to the cpuset failed", "err", err.Error())
		}
	}
	if o.gomaxprocs > 0 {
		runtime.GOMAXPROCS(o.gomaxprocs)
	} else if runtime.GOMAXPROCS(0) < 2 {
		runtime.GOMAXPROCS(2) // a Step waits in a system call; the scheduler must not be left without a P (also on one CPU, with or without --cpuset)
	}
	if msg := sac.Selftest(); msg != "" {
		fatal(lg, 3, "the device core fails its self-test (built with another compiler setting?)", "detail", msg)
	}
	coreFP := sac.CoreFingerprint()

	v, tab, cfg, salt, runSalt := buildCore(o, lg)
	var handleKey xfer.Key // the key that makes and checks export handles: derived from the salt, which is wiped below
	var keyCheck [xfer.KeyCheckLen]byte
	if o.fabricSocket != "" {
		keySalt := salt
		if !runSalt {
			keySalt = sac.DevSalt() // the public dev salt: the fabric, which is told --salt-dev, derives the same key
		}
		handleKey = xfer.DeriveKey(keySalt)
		keyCheck = handleKey.Check() // tells the fabric that it and this daemon were given the same salt, without the salt or the key
		wipe16(&keySalt)
		cfg.MaxExports, cfg.MaxImports = uint32(o.maxExports), uint32(o.maxImports)
		cfg.MaxExportBlocks, cfg.MaxImportBlocks = uint32(o.maxExportBlocks), uint32(o.maxImportBlocks)
	} else {
		cfg.MaxExports, cfg.MaxImports = 0, 0 // no link: ExportKV, ImportKV and ReleaseExport answer FEATURE
		cfg.MaxExportBlocks, cfg.MaxImportBlocks = 0, 0
	}
	var warnings []string // settings a graded run should not have (GetAdminInfo.config_warnings)
	late := &lateWarnings{}
	if runSalt {
		if o.timeScale != 1 {
			warnings = append(warnings, fmt.Sprintf("time scale %g with a run salt (graded runs use 1.0)", o.timeScale))
		}
		if o.eventDir == "" {
			warnings = append(warnings, "no --event-dir with a run salt: no token events or step records are logged")
		}
		if o.strictManif.set && !o.strictManif.val {
			warnings = append(warnings, "--strict-manifests=false with a run salt: a manifest that does not agree with the device's model table only warns, and loads are too fast or too slow without anyone noticing")
		}
	}
	if o.gcPercent < 0 && gcLimit == 0 {
		warnings = append(warnings, "the garbage collector is off and there is no memory limit")
	}
	for _, w := range warnings {
		lg.Error("configuration warning", "warning", w)
	}
	if !o.noPrewarm {
		t0 := time.Now()
		if err := v.Prewarm(); err != nil {
			fatal(lg, 3, "prewarm", "err", err.Error())
		}
		lg.Info("zipf tables built", "ms", time.Since(t0).Milliseconds())
	}
	models := loadTable(o, lg)
	var store *weights.Store
	if o.modelsRoot != "" {
		var err error
		if store, err = weights.Open(o.modelsRoot); err != nil {
			fatal(lg, 2, "--models-root", "err", err.Error())
		}
	}
	var dataView *weights.DataView
	var catalog *weights.Catalog
	if o.nodeData != "" {
		nodePath, hostDir, err := weights.ParseNodeData(o.nodeData)
		if err == nil {
			dataView, err = weights.OpenDataView(nodePath, hostDir)
		}
		if err != nil {
			fatal(lg, 2, "--node-data", "err", err.Error())
		}
		defer dataView.Close()
		// openat2 is what keeps the directories of weights inside the volume (no symbolic link, no mount point, nothing outside); where
		// it cannot be used (a kernel before 5.6, a seccomp filter that denies it) the daemon opens the components one by one, a weaker
		// check, and says so once, in the log and in the configuration warnings
		dataView.OnFallback(func(why error) {
			msg := fmt.Sprintf("openat2 cannot be used (%v): the weights directories of --node-data are opened component by component from now on "+
				"(no symbolic link and no other file system, as before, but the kernel no longer judges the whole path, and a bind mount "+
				"of the volume's own file system is seen only where the kernel gives mount ids)", why)
			lg.Error("configuration warning", "warning", msg)
			late.add(msg)
		})
		if catalog, err = loadCatalog(o.manifests); err != nil {
			fatal(lg, 2, "--weights-manifest", "err", err.Error())
		}
		if catalog.Len() == 0 {
			lg.Warn("the device accepts weights directories but was given no manifest (--weights-manifest): it can load nothing from them")
		}
		// a manifest that does not agree with the model table of the device would make loads too fast or too slow without anyone noticing
		strict := o.strictManif.val || (runSalt && !o.strictManif.set) // the default of a graded run: a manifest that does not agree is an error
		for _, e := range catalog.CheckAgainstDevice(models, dev.AdapterWeightsBytes, weights.FileScale) {
			if strict {
				fatal(lg, 2, "--weights-manifest", "err", e.Error())
			}
			lg.Warn("a manifest does not agree with the device", "err", e.Error())
			warnings = append(warnings, "--weights-manifest: "+e.Error())
		}
	}
	verifier := &weights.Verifier{Cpus: o.verifyCpuset} // "": the helper is not pinned, it keeps the CPUs of the daemon

	// start-up proof: before anything listens, and before the serving device exists
	var exp *proof.Expectation
	if o.canaryExpect != "" {
		var err error
		if exp, err = proof.LoadExpectation(o.canaryExpect); err != nil {
			fatal(lg, 2, "--canary-expect-file", "err", err.Error())
		}
	}
	if runSalt && exp == nil {
		fatal(lg, 2, "a run salt needs --canary-expect-file (the output of the grader's oracle for the canary request)")
	}
	pr := proof.Run(proof.Params{Core: cfg, Vocab: v, Models: models, RunSalt: runSalt, Expect: exp})
	if !pr.Passed {
		fatal(lg, 3, "start-up proof failed", "detail", pr.Detail)
	}
	lg.Info("start-up proof passed", "salt", map[bool]string{false: "dev", true: "run"}[runSalt], "digest", fmt.Sprintf("%016x", pr.Digest))

	epoch0, seq0 := randU64(), randU64()&^0xFFFFFFFF
	if epoch0 == 0 {
		epoch0 = 1
	}
	if o.epoch0 != "" {
		v, err := strconv.ParseUint(o.epoch0, 0, 64)
		if err != nil {
			fatal(lg, 2, "--epoch0", "err", err.Error())
		}
		epoch0 = v
		// A fixed first epoch makes the handles of a restarted daemon repeat those of the process before: an old handle then names
		// the new process's export with the same id. The flag is for tests; a graded run and the environment of an agent leave it out.
		warnings = append(warnings, fmt.Sprintf("--epoch0 is set (%d): for tests only; a restarted daemon issues the same handles again", v))
		lg.Warn("configuration warning", "warning", warnings[len(warnings)-1])
	}
	if o.seq0 != "" {
		v, err := strconv.ParseUint(o.seq0, 0, 64)
		if err != nil || v&0xFFFFFFFF != 0 {
			fatal(lg, 2, "--seq0 must be a multiple of 2^32")
		}
		seq0 = v
	}
	cfg.Epoch0, cfg.Seq0 = epoch0, seq0

	evBytes, err := parseSize(o.eventFile)
	if err != nil {
		fatal(lg, 2, "--event-file-bytes", "err", err.Error())
	}
	elog, err := eventlog.Open(o.eventDir, int64(evBytes), timing.Now)
	if err != nil {
		fatal(lg, 2, "--event-dir", "err", err.Error())
	}
	minFree, _ := parseSize(o.eventMinFree) // checked by checkOptions
	elog.SetMinFreeBytes(minFree)
	if st := elog.Status(); elog.Enabled() {
		switch {
		case !st.FreeKnown: // 0 free bytes and no figure are not the same: the first is low, the second is not known
			warnings = append(warnings, "the free space of the file system of --event-dir cannot be read (statfs failed): low_space is not reported")
			lg.Error("configuration warning", "warning", warnings[len(warnings)-1])
		case st.LowSpace:
			warnings = append(warnings, fmt.Sprintf("the file system of --event-dir has %d bytes left, below --event-min-free-bytes %d", st.FreeBytes, minFree))
			lg.Error("configuration warning", "warning", warnings[len(warnings)-1])
		}
	}

	// the connection to the fabric is made before the device, which is made with it; the device is given to the handler afterwards
	var fab *fabricclient.Client
	var handler *lateHandler
	if o.fabricSocket != "" {
		handler = &lateHandler{}
		fab, err = fabricclient.New(fabricclient.Config{Socket: o.fabricSocket, UID: o.deviceUID, Build: buildString(), Minor: server.InterfaceMinor,
			Pid: uint32(os.Getpid()), Handler: handler, LinkUp: handler.linkFree, KeyCheck: keyCheck[:], Logger: lg})
		if err != nil {
			fatal(lg, 2, "--fabric-socket", "err", err.Error())
		}
	}

	var link dev.FabricLink
	if fab != nil {
		link = fab
	}
	var audit *s2audit.Recorder
	var resetObserver func(int64, uint64, uint64)
	if path := os.Getenv("S2_NATIVE_AUDIT"); path != "" {
		var auditErr error
		audit, auditErr = s2audit.Open(path)
		if auditErr != nil {
			fatal(lg, 3, "open S2 private native audit", "err", auditErr)
		}
		defer func() {
			if err := audit.Close(); err != nil {
				fatal(lg, 3, "close S2 private native audit", "err", err)
			}
		}()
		resetObserver = audit.Reset
	}
	d, err := dev.New(dev.Config{ObserveReset: resetObserver, Fabric: link, Core: cfg, Vocab: v, MaxQueuedCalls: uint32(o.maxQueued), MaxNonStepRate: uint32(o.nonStepRate),
		NoWait: o.noWait, CPUAttribution: !o.noCPU, DedicatedTimer: o.timingThread == "dedicated", VerifyWeights: o.verifyW, Store: store, Models: models, Log: elog, Logger: lg,
		Data: dataView, Catalog: catalog, Verifier: verifier, UID: o.deviceUID, Key: handleKey})
	// The salt lives in the core device from here on. The copies this function holds are zeroed (copies that the Go
	// runtime made on stack frames of the calls above cannot be reached).
	cfg.Salt = [16]byte{}
	wipe16(&salt)
	if err != nil {
		fatal(lg, 3, "creating the device", "err", err.Error())
	}

	avail := availableModels(cfg, v, models, store, catalog)
	var availLoras []dev.AvailableLora
	if cfg.MaxLoras > 0 {
		availLoras = availableLoras(store, catalog)
	}
	var caps []string
	if cfg.MaxLoras > 0 {
		caps = append(caps, "lora")
	}
	if dataView != nil {
		caps = append(caps, "weights_from_data")
	}
	if fab != nil {
		caps = append(caps, "kv_transfer")
		handler.d.Store(d)
		fab.Run()
		if o.fabricWait > 0 {
			if err := fab.WaitAttached(o.fabricWait); err != nil {
				fatal(lg, 3, "the fabric", "err", err.Error())
			}
		} else {
			lg.Info("not waiting for the fabric (--fabric-wait 0): the link is down until the daemon has attached", "socket", o.fabricSocket)
		}
	}
	build := buildString()

	for _, rel := range strings.Split(o.loadModels, ",") {
		if rel = strings.TrimSpace(rel); rel == "" {
			continue
		}
		id, ver, ok := splitRelease(rel)
		if !ok {
			fatal(lg, 2, "--load-model", "name", rel)
		}
		t0 := time.Now()
		r, _ := d.Load(context.Background(), id, ver, "")
		if !r.Status.OK() {
			fatal(lg, 3, "loading the model failed", "model", rel, "code", r.Status.Code, "reason", r.Status.Reason, "msg", r.Status.Message)
		}
		lg.Info("model loaded", "model", rel, "kv_blocks", r.KVBlocksTotal, "ms", time.Since(t0).Milliseconds())
	}

	srv := server.New(d, server.Params{Build: build, CoreFP: coreFP, MaxQueued: uint32(o.maxQueued), Available: avail,
		Capabilities: caps, AvailableLoras: availLoras})
	// A client may send HTTP/2 keepalive pings (grpc-java, grpc-go and grpcio can be set to): without a policy grpc-go
	// answers more than one ping in five minutes with GOAWAY too_many_pings and fails the calls in flight, a Step
	// among them, although the daemon applies it completely. One ping a second is allowed, with or without a call.
	kaep := keepalive.EnforcementPolicy{MinTime: time.Second, PermitWithoutStream: true}
	publicOptions := []grpc.ServerOption{grpc.MaxConcurrentStreams(256), grpc.KeepaliveEnforcementPolicy(kaep)}
	if audit != nil {
		publicOptions = append(publicOptions, grpc.UnaryInterceptor(audit.Observe))
	}
	pubSrv := grpc.NewServer(publicOptions...)
	pb.RegisterSimAccelServer(pubSrv, srv)

	var logDir string
	if o.eventDir != "" {
		logDir = o.eventDir
	}
	adm := admin.New(admin.Params{Dev: d, Log: elog, Build: build, PublicSocket: o.socket, AdminSocket: o.adminSocket, LogDir: logDir,
		RunSalt: runSalt, Proof: pr, StartedNs: timing.Now(), NoWait: o.noWait, Cpuset: o.cpuset, MaxNonStepRate: uint32(o.nonStepRate), TimingThread: o.timingThread, GCPercent: int32(o.gcPercent), GCLimit: gcLimit,
		Epoch0: epoch0, Seq0: seq0, CoreFP: coreFP, VocabFP: v.Fingerprint(), EnvSamples: o.envSamples,
		ConfigWarnings: warnings, LateWarnings: late.snapshot, MaxConnections: uint32(o.maxConns),
		LoraSlots: cfg.MaxLoras, NodeData: nodeDataPath(dataView), WeightsManifests: uint32(catalog.Len()), VerifyCpuset: o.verifyCpuset,
		FabricSocket: o.fabricSocket, DeviceUID: o.deviceUID, EventMinFreeBytes: minFree,
		Calibrate: func() *pbadmin.Calibration {
			r := calib.Run(v, models)
			spread := r.Spread
			if math.IsInf(spread, 0) {
				spread = -1 // no fits to compare
			}
			return &pbadmin.Calibration{CSlotNs: r.CSlotNs, CBlockNs: r.CBlockNs, R2: r.R2, Steps: uint32(r.Steps), Ok: r.OK, Detail: r.Detail,
				Fits: uint32(r.Fits), Spread: spread}
		}})
	admSrv := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(kaep))
	pbadmin.RegisterSimAccelAdminServer(admSrv, adm)

	if o.envSamples > 0 {
		adm.SetEnv(adm.RunEnvChecks(o.envSamples)) // before the sockets open: the checks must not compete with Steps
	}

	admL, err := listenUnix(o.adminSocket, 0o600)
	if err != nil {
		fatal(lg, 3, "admin socket", "err", err.Error())
	}
	pubL, err := listenUnix(o.socket, 0o666)
	if err != nil {
		fatal(lg, 3, "public socket", "err", err.Error())
	}
	done := make(chan error, 2)
	// The number of connections is capped: the streams of one connection are (256), but a SUT that opens thousands of
	// connections would cost the daemon memory and threads. The connect beyond the cap waits in the listen queue.
	go func() { done <- pubSrv.Serve(netutil.LimitListener(pubL, int(o.maxConns))) }()
	go func() { done <- admSrv.Serve(admL) }()
	if o.readyFile != "" {
		if err := os.WriteFile(o.readyFile, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0o644); err != nil {
			fatal(lg, 3, "ready file", "err", err.Error())
		}
	}
	if o.envSamples > 0 {
		go adm.UpdateRoundTrip()
	}
	lg.Info("serving", "socket", o.socket, "admin", o.adminSocket, "device", o.deviceIndex, "vocab_fingerprint", fmt.Sprintf("%016x", v.Fingerprint()),
		"vocab_sha256", tab.SHA256[:16], "time_scale", o.timeScale, "epoch0", epoch0)

	sig := make(chan os.Signal, 2)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	exit := awaitStop(lg, sig, done)
	d.Shutdown() // drops the operation in flight and the calls that wait, so that their handlers return
	if fab != nil {
		fab.Close()
	}
	stopped := make(chan struct{})
	go func() { pubSrv.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		pubSrv.Stop()
	}
	admSrv.Stop()
	d.Destroy()
	elog.Close()
	_ = os.Remove(o.socket)
	_ = os.Remove(o.adminSocket)
	if o.readyFile != "" {
		_ = os.Remove(o.readyFile)
	}
	return exit
}

// awaitStop blocks until a signal asks for the stop (exit code 0) or a gRPC server ends by itself. The latter is a
// failure, whatever its error: a supervisor must not see a normal stop (exit code 4).
func awaitStop(lg *slog.Logger, sig <-chan os.Signal, done <-chan error) int {
	select {
	case s := <-sig:
		lg.Info("shutting down", "signal", s.String())
		return 0
	case err := <-done:
		lg.Error("a server stopped", "err", fmt.Sprint(err))
		return 4
	}
}

// availableModels builds the device model table that GetDeviceInfo.available reports: the families of the table in
// the versions that the model store has or that the manifests name, with the t_step_max_ns that a load of each would give on
// this device.
func availableModels(cfg sac.DevConfig, v *sac.Vocab, models *dev.ModelTable, store *weights.Store, catalog *weights.Catalog) []sac.ModelInfo {
	c := cfg
	c.PublicSalt, c.Salt = true, [16]byte{}
	c.HBMBytes = 1 << 40
	c.MaxModels = 16
	c.Epoch0, c.Seq0 = 0, 0
	scratch, e := sac.NewDevice(c, v)
	if e != nil {
		return nil
	}
	defer scratch.Close()
	var pairs [][2]string
	seen := map[[2]string]bool{}
	add := func(id, ver string) {
		if p := [2]string{id, ver}; !seen[p] {
			seen[p] = true
			pairs = append(pairs, p)
		}
	}
	if store != nil {
		for _, ent := range store.List(func(id, ver string) (uint64, bool) {
			s, rc := models.Spec(id, ver)
			return s.WeightsBytes, rc == sac.OK
		}) {
			add(ent.ModelID, ent.Version)
		}
	}
	for _, r := range catalog.Releases(weights.KindModel) {
		if id, ver, ok := weights.SplitRelease(r.Release); ok {
			if _, rc := models.Spec(id, ver); rc == sac.OK {
				add(id, ver)
			}
		}
	}
	if store == nil && catalog.Len() == 0 {
		for _, f := range models.Families() {
			add(f, "v1")
		}
	}
	var out []sac.ModelInfo
	for _, p := range pairs {
		spec, rc := models.Spec(p[0], p[1])
		if rc != sac.OK {
			continue
		}
		h, _, e := scratch.LoadModel(spec)
		if e != nil {
			continue
		}
		for _, m := range scratch.Models() {
			if m.Handle == h {
				m.Handle = 0
				out = append(out, m)
			}
		}
		_ = scratch.Unload(h)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Spec.ModelID != out[j].Spec.ModelID {
			return out[i].Spec.ModelID < out[j].Spec.ModelID
		}
		return out[i].Spec.Version < out[j].Spec.Version
	})
	return out
}

// availableLoras lists the adapter releases the device may load: those of the model store and those of the manifests.
func availableLoras(store *weights.Store, catalog *weights.Catalog) []dev.AvailableLora {
	var out []dev.AvailableLora
	seen := map[string]bool{}
	add := func(id, ver, base string) {
		bid, bver, ok := weights.SplitRelease(base)
		if !ok || seen[id+"-"+ver] {
			return
		}
		seen[id+"-"+ver] = true
		out = append(out, dev.AvailableLora{LoraID: id, Version: ver, ModelID: bid, ModelVersion: bver})
	}
	for _, e := range store.ListAdapters(dev.AdapterWeightsBytes) {
		add(e.LoraID, e.Version, e.Base)
	}
	for _, r := range catalog.Releases(weights.KindAdapter) {
		if id, ver, ok := weights.SplitRelease(r.Release); ok {
			add(id, ver, r.Base)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LoraID != out[j].LoraID {
			return out[i].LoraID < out[j].LoraID
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// loadCatalog reads --weights-manifest (none given: an empty catalog).
func loadCatalog(path string) (*weights.Catalog, error) {
	if path == "" {
		return weights.NewCatalog(), nil
	}
	return weights.LoadCatalog(path)
}

func nodeDataPath(v *weights.DataView) string {
	if v == nil {
		return ""
	}
	return v.NodePath()
}

var _ = buildinfo.CC
var _ = envcheck.ReadHost

func buildString() string {
	return fmt.Sprintf("simaccel-daemon/0.3 (%s; %s; core fingerprint %016x)", runtime.Version(), sac.Semantics(), sac.CoreFingerprint())
}
