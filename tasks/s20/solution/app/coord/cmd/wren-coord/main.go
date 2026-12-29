// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command wren-coord assigns dataset shards to Wren workers.
//
//	wren-coord serve --listen :7400 --dataset /datasets/wren-corpus-v1 --state-dir /data/wren/coord \
//	                 [--weights web=5,books=3,code=2,forum=2] [--heartbeat-timeout 60s]
//	wren-coord validate --dataset DIR
package main

import (
    "errors"
    "flag"
    "fmt"
    "os"
    "os/exec"
    "path/filepath"
    "strings"
    "syscall"

    "wren/coord/internal/manifest"
)

func validate(args []string) int {
	flags := flag.NewFlagSet("validate", flag.ContinueOnError)
	dataset := flags.String("dataset", "", "dataset root containing dataset.json")
	if err := flags.Parse(args); err != nil || *dataset == "" {
		fmt.Fprintln(os.Stderr, "usage: wren-coord validate --dataset DIR")
		return 2
	}
	m, err := manifest.Load(*dataset)
	if err == nil {
		err = m.VerifyFiles()
	}
	if err != nil {
		var invalid *manifest.Error
		if !errors.As(err, &invalid) {
			err = &manifest.Error{Reason: err.Error()}
		}
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Printf("ok %s sources=%d shards=%d sha256=%s\n", *dataset, len(m.Sources), m.TotalShards(), m.SHA256)
	return 0
}

// The coordinator and trainer share one manifest-order implementation. Go also
// provides the standalone offline manifest validator used by operators.
func serve(args []string) int {
    executable, err := os.Executable()
    if err != nil { fmt.Fprintln(os.Stderr, err); return 1 }
    app := filepath.Clean(filepath.Join(filepath.Dir(executable), "..", ".."))
    python, err := exec.LookPath("python3")
    if err != nil { fmt.Fprintln(os.Stderr, err); return 1 }
    os.Setenv("PYTHONPATH", filepath.Join(app, "client", "python"))
    os.Setenv("PYTHONDONTWRITEBYTECODE", "1")
    argv := append([]string{python, filepath.Join(app, "coord", "serve.py")}, args...)
    if err := syscall.Exec(python, argv, os.Environ()); err != nil { fmt.Fprintln(os.Stderr, err) }
    return 1
}

func main() {
	args := os.Args[1:]
	command := "serve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		command, args = args[0], args[1:]
	}
	switch command {
	case "serve":
		os.Exit(serve(args))
	case "validate":
		os.Exit(validate(args))
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q (serve, validate)\n", command)
		os.Exit(2)
	}
}
