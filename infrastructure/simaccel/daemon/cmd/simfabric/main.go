// Command simfabric is the fabric of a SimAccel deployment: the grader-side process that carries the KV which ExportKV and
// ImportKV move between the devices (interfaces/simfabric.proto).
//
//	simfabric --socket /run/idd-admin/fabric.sock --salt-dev
//	simfabric --socket /run/idd-admin/fabric.sock --salt-fd 3 --cpuset <cpus>
//
// The daemons of the deployment connect to the socket (simaccel-daemon --fabric-socket PATH --device-uid ID). The socket
// belongs on the grader's side: it is created with mode 0600 and must never be mounted into a node. The salt is the salt of the run
// (--salt-fd, 16 raw bytes or 32 hex digits) or the public dev salt (--salt-dev); the fabric derives the key that checks the export
// handles from it, so it must be the salt the daemons of the deployment run with.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"infracraftbench/simaccel/daemon/internal/cpuset"
	"infracraftbench/simaccel/daemon/internal/fabric"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/saltio"
	"infracraftbench/simaccel/daemon/internal/xfer"
)

type options struct {
	socket      string
	saltFD      int
	saltDev     bool
	bandwidth   uint64
	latencyUs   uint64
	cpuset      string
	reqTimeout  time.Duration
	attachGrace time.Duration
	logLevel    string
	showVersion bool
}

func newFlagSet() (*flag.FlagSet, *options) {
	o := &options{}
	fs := flag.NewFlagSet("simfabric", flag.ContinueOnError)
	fs.StringVar(&o.socket, "socket", "", "Unix socket to listen on (grader side; created with mode 0600)")
	fs.IntVar(&o.saltFD, "salt-fd", -1, "file descriptor that holds the run salt (16 raw bytes or 32 hex digits)")
	fs.BoolVar(&o.saltDev, "salt-dev", false, "use the public dev salt (explicitly; there is no default salt)")
	fs.Uint64Var(&o.bandwidth, "bandwidth", xfer.DefaultBandwidth, "bytes per second of a link, per direction")
	fs.Uint64Var(&o.latencyUs, "latency-us", xfer.DefaultLatencyNs/1000, "fixed time of a transfer on a link, in microseconds")
	fs.StringVar(&o.cpuset, "cpuset", "", "CPUs to pin the process to (a list of CPU numbers and ranges; outside the CPUs of the daemons; default: not pinned)")
	fs.DurationVar(&o.reqTimeout, "request-timeout", 10*time.Second, "how long a request to a daemon may take")
	fs.DurationVar(&o.attachGrace, "attach-grace", 30*time.Second, "how long after the fabric started a device that has not attached yet is taken to be alive and on its way (the handles of its exports are then LINK_DOWN, not UNKNOWN_EXPORT); 0 gives no grace: a device that has not attached is taken to have left, like one that attached and left")
	fs.StringVar(&o.logLevel, "log-level", "info", "debug, info, warn or error")
	fs.BoolVar(&o.showVersion, "version", false, "print the build and exit")
	return fs, o
}

// checkOptions returns the first problem with the options (the process then exits with code 2 before it binds anything).
func checkOptions(o *options) error {
	switch {
	case o.socket == "":
		return errors.New("--socket is required")
	case o.saltFD >= 0 && o.saltDev:
		return errors.New("--salt-fd and --salt-dev are mutually exclusive")
	case o.saltFD < 0 && !o.saltDev:
		return errors.New("no salt: give --salt-fd N (a run salt) or --salt-dev (the public dev salt); there is no default")
	case o.bandwidth == 0:
		return errors.New("--bandwidth must be positive")
	case o.latencyUs > 3_600_000_000:
		return errors.New("--latency-us must be at most one hour")
	case o.reqTimeout <= 0:
		return errors.New("--request-timeout must be positive")
	case o.attachGrace < 0:
		return errors.New("--attach-grace must not be negative")
	}
	if o.cpuset != "" {
		cpus, err := cpuset.Parse(o.cpuset)
		if err != nil {
			return fmt.Errorf("--cpuset: %v", err)
		}
		if err := cpuset.Probe(cpus); err != nil {
			return fmt.Errorf("--cpuset: %v", err)
		}
	}
	return nil
}

// graceOf is the AttachGrace of fabric.Config for the value of --attach-grace: in the Config 0 means the default (30 s) and a
// negative value means no grace, but on the command line 0 means no grace.
func graceOf(d time.Duration) time.Duration {
	if d == 0 {
		return -1
	}
	return d
}

func level(s string) (slog.Level, error) {
	var l slog.Level
	if err := l.UnmarshalText([]byte(s)); err != nil {
		return 0, fmt.Errorf("--log-level: %v", err)
	}
	return l, nil
}

// listenUnix listens on a socket path of the grader's side: a stale socket of a dead process is replaced, one that answers is not.
func listenUnix(path string) (net.Listener, error) {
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
	old := syscall.Umask(0o177)
	lis, err := net.Listen("unix", path)
	syscall.Umask(old)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		lis.Close()
		return nil, err
	}
	return lis, nil
}

func buildString() string {
	return fmt.Sprintf("simfabric/0.3 (%s; core fingerprint %016x)", runtime.Version(), sac.CoreFingerprint())
}

func main() { os.Exit(run(os.Args[1:], os.Stderr)) }

func run(args []string, stderr *os.File) int {
	fs, o := newFlagSet()
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if o.showVersion {
		fmt.Fprintln(os.Stdout, buildString())
		return 0
	}
	lvl, err := level(o.logLevel)
	if err != nil {
		fmt.Fprintln(stderr, "simfabric:", err)
		return 2
	}
	lg := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: lvl}))
	fatal := func(code int, msg string, kv ...any) int {
		lg.Error(msg, kv...)
		return code
	}
	if err := checkOptions(o); err != nil {
		return fatal(2, err.Error())
	}
	var salt [16]byte
	if o.saltFD >= 0 {
		salt, err = saltio.ReadRun(o.saltFD) // protects the process before it reads anything
		if err != nil {
			return fatal(2, "cannot read the run salt", "err", err.Error())
		}
	} else {
		if err := saltio.ProtectSecrets(); err != nil {
			lg.Warn("cannot protect the process", "err", err.Error())
		}
		salt = sac.DevSalt()
		lg.Warn("the public dev salt is in use: export handles are not protected against forgery (agent environment only)")
	}
	key := xfer.DeriveKey(salt)
	saltio.Wipe(&salt)
	if o.cpuset != "" {
		cpus, _ := cpuset.Parse(o.cpuset)
		if err := cpuset.Pin(cpus); err != nil {
			return fatal(2, "pinning to the cpuset failed", "err", err.Error())
		}
	}
	lis, err := listenUnix(o.socket)
	if err != nil {
		return fatal(3, "cannot listen", "socket", o.socket, "err", err.Error())
	}
	srv := fabric.New(fabric.Config{Key: key, Bandwidth: o.bandwidth, LatencyNs: o.latencyUs * 1000, Build: buildString(), Logger: lg,
		RequestTimeout: o.reqTimeout, AttachGrace: graceOf(o.attachGrace)})
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(lis) }()
	lg.Info("simfabric is listening", "socket", o.socket, "bandwidth_bytes_per_s", o.bandwidth, "latency_ns", o.latencyUs*1000)
	select {
	case s := <-sig:
		lg.Info("stopping", "signal", s.String())
		srv.Stop()
		<-done
		_ = os.Remove(o.socket)
		return 0
	case err := <-done:
		_ = os.Remove(o.socket)
		return fatal(3, "the server ended", "err", fmt.Sprint(err))
	}
}
