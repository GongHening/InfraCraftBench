// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command wren-coord runs the coordinator and validates datasets offline.
//
//	wren-coord serve --listen 0.0.0.0:7400 --dataset /datasets/wren-corpus-v1 --state-dir /data/wren/coord \
//	                 [--workers data-0,data-1]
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

// serve replaces this process by the Python service, so the PID that deploy.sh recorded stays that of the coordinator.
// The service is in Python because it shares client/python/wrenloader with the trainers: tokenization, plans and sample
// order must agree between them to the bit.
func serve(args []string) int {
	executable, err := os.Executable()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	app := filepath.Clean(filepath.Join(filepath.Dir(executable), "..", ".."))
	os.Setenv("PYTHONPATH", filepath.Join(app, "client", "python"))
	os.Setenv("PYTHONDONTWRITEBYTECODE", "1")
	argv := append([]string{python, filepath.Join(app, "coord", "serve.py")}, args...)
	fmt.Fprintln(os.Stderr, syscall.Exec(python, argv, os.Environ()))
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
