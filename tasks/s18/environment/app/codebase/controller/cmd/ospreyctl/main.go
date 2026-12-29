// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Command ospreyctl is the command-line client of the Osprey controller API.
//
// Exit status: 0 for a 2xx response, 1 for any other HTTP status, 2 for usage
// or transport errors. The response body is printed to stdout unchanged.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: ospreyctl [-api URL] COMMAND [ARGS]
  submit FILE          submit a job spec (JSON)
  list                 list jobs
  status JOB           show one job
  cancel JOB           cancel a job
  resize JOB WORLD     request a new world size
  checkpoints JOB      list committed checkpoints
  events JOB           list job events`)
}

func main() {
	defaultAPI := os.Getenv("OSPREY_API")
	if defaultAPI == "" {
		defaultAPI = "http://controller:8080"
	}
	api := flag.String("api", defaultAPI, "controller base URL")
	flag.Usage = usage
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}
	need := func(count int) {
		if len(args) != count {
			usage()
			os.Exit(2)
		}
	}
	var method, path string
	var body []byte
	switch args[0] {
	case "submit":
		need(2)
		raw, err := os.ReadFile(args[1])
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		method, path, body = http.MethodPost, "/v1/jobs", raw
	case "list":
		need(1)
		method, path = http.MethodGet, "/v1/jobs"
	case "status":
		need(2)
		method, path = http.MethodGet, "/v1/jobs/"+args[1]
	case "cancel":
		need(2)
		method, path = http.MethodPost, "/v1/jobs/"+args[1]+"/cancel"
	case "resize":
		need(3)
		world, err := strconv.Atoi(args[2])
		if err != nil {
			fmt.Fprintln(os.Stderr, "WORLD must be an integer")
			os.Exit(2)
		}
		raw, _ := json.Marshal(map[string]int{"world_size": world})
		method, path, body = http.MethodPost, "/v1/jobs/"+args[1]+"/resize", raw
	case "checkpoints":
		need(2)
		method, path = http.MethodGet, "/v1/jobs/"+args[1]+"/checkpoints"
	case "events":
		need(2)
		method, path = http.MethodGet, "/v1/jobs/"+args[1]+"/events"
	default:
		usage()
		os.Exit(2)
	}
	request, err := http.NewRequest(method, strings.TrimRight(*api, "/")+path, bytes.NewReader(body))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: 30 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	os.Stdout.Write(payload)
	if response.StatusCode/100 != 2 {
		os.Exit(1)
	}
}
