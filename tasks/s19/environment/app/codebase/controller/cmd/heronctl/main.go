// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command heronctl is a thin CLI over the Heron controller API.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func usage(out io.Writer) {
	fmt.Fprintln(out, "usage: heronctl [--api URL] submit FILE | list | status JOB | events JOB | checkpoints JOB | cancel JOB")
}

func exitCode(status int) int {
	switch {
	case status/100 == 2:
		return 0
	case status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge:
		return 2
	case status == http.StatusNotFound:
		return 3
	case status == http.StatusConflict:
		return 4
	}
	return 1
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("heronctl", flag.ContinueOnError)
	flags.SetOutput(stderr)
	api := flags.String("api", envOr("HERON_API_URL", "http://127.0.0.1:7400"), "controller API URL")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	rest := flags.Args()
	if len(rest) == 0 {
		usage(stderr)
		return 2
	}
	var method, path string
	var body []byte
	needJob := func() bool {
		if len(rest) != 2 {
			usage(stderr)
			return false
		}
		return true
	}
	switch rest[0] {
	case "submit":
		if !needJob() {
			return 2
		}
		data, err := os.ReadFile(rest[1])
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		method, path, body = http.MethodPost, "/v1/jobs", data
	case "list":
		method, path = http.MethodGet, "/v1/jobs"
	case "status", "events", "checkpoints", "cancel":
		if !needJob() {
			return 2
		}
		method, path = http.MethodGet, "/v1/jobs/"+rest[1]
		switch rest[0] {
		case "events":
			path += "/events"
		case "checkpoints":
			path += "/checkpoints"
		case "cancel":
			method, path = http.MethodPost, path+"/cancel"
		}
	default:
		usage(stderr)
		return 2
	}
	req, err := http.NewRequest(method, *api+path, bytes.NewReader(body))
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer resp.Body.Close()
	if _, err := io.Copy(stdout, resp.Body); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return exitCode(resp.StatusCode)
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
