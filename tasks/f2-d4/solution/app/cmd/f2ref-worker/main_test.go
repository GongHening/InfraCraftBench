// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"f2ref/internal/engine"
	"f2ref/internal/link"
	pb "f2ref/internal/pb"
	"f2ref/internal/process"
	"f2ref/internal/shared"
)

type fakeTok struct{}

func (fakeTok) Fingerprint() uint64  { return 0x819c0d4ed7d64999 }
func (fakeTok) TokenBytes() [][]byte { return nil }

// deadDevice is a device that takes calls and answers none of them, as far as the engine can tell: a model that never finishes loading.
type deadDevice struct {
	engine.Device
	calls  atomic.Int32
	closed atomic.Bool
}

func (d *deadDevice) GetDeviceInfo(ctx context.Context) (*pb.GetDeviceInfoResponse, error) {
	d.calls.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (d *deadDevice) Close() error {
	d.closed.Store(true)
	return nil
}

func partsWith(dev engine.Device) parts {
	return parts{
		tokenizer: func(string) (tokenizer, error) { return fakeTok{}, nil },
		device:    func(string) (engine.Device, error) { return dev, nil },
	}
}

var testLimits = process.Limits{Poll: 10 * time.Millisecond, Drain: 5 * time.Second, Close: 200 * time.Millisecond, HTTPClose: time.Second, ReadHeader: time.Second}

func goodArgs(listen string) []string {
	return []string{"--listen", listen, "--device-socket", "/run/idd/simaccel-0.sock", "--model-id", "sim-7b-v1", "--model-path", "/models/sim-7b-v1"}
}

// While the model loads the worker says so, refuses jobs, and still ends with code 0 when it is told to.
func TestAWorkerWhoseModelIsLoading(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	dev := &deadDevice{}
	sig, exit := make(chan os.Signal, 1), make(chan int, 1)
	go func() { exit <- run(goodArgs(addr), sig, partsWith(dev), testLimits, io.Discard) }()

	client := &http.Client{Timeout: 5 * time.Second}
	var st link.State
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get("http://" + addr + link.StatePath)
		if err == nil {
			err = json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st.Started || st.Loaded || st.Leaving || st.Boot == 0 {
		t.Errorf("the state is %+v", st)
	}
	payload, err := json.Marshal(link.Assignment{
		Job: shared.Job{Tag: "t", Prompt: []uint32{1}, MaxTokens: 1}, Boot: st.Boot, Uptime: st.Uptime,
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Post("http://"+addr+link.JobsPath, "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Errorf("a job is answered with %s", resp.Status)
	}

	begin := time.Now()
	sig <- syscall.SIGTERM
	select {
	case code := <-exit:
		if code != 0 {
			t.Errorf("exit code %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the worker does not end")
	}
	if took := time.Since(begin); took < lastJob {
		t.Errorf("the worker ended after %v and has to wait %v for a job that is on its way", took, lastJob)
	}
	if dev.calls.Load() == 0 || !dev.closed.Load() {
		t.Errorf("the device got %d calls and was closed: %t", dev.calls.Load(), dev.closed.Load())
	}
}

func TestParseOptions(t *testing.T) {
	good := goodArgs("10.0.0.1:8002")
	var out bytes.Buffer
	o, err := parseOptions(append(good, "--prefill-chunk", "256", "--vocab", "/v", "--log-level", "warn"), &out)
	if err != nil || o.listen != "10.0.0.1:8002" || o.deviceSocket != "/run/idd/simaccel-0.sock" || o.modelID != "sim-7b-v1" ||
		o.modelPath != "/models/sim-7b-v1" || o.prefillChunk != 256 || o.vocab != "/v" || o.logLevel.String() != "WARN" {
		t.Errorf("%+v, %v: %s", o, err, &out)
	}
	if o, err = parseOptions(good, &out); err != nil || o.prefillChunk != 2048 || o.vocab == "" || o.logLevel.String() != "INFO" {
		t.Errorf("defaults: %+v, %v: %s", o, err, &out)
	}
	bad := [][]string{append(good, "--prefill-chunk", "0"), append(good, "--prefill-chunk", "8193"), append(good, "more"), append(good, "--more"),
		append(good, "--log-level", "loud")}
	for i := 0; i < len(good); i += 2 {
		bad = append(bad, append(good[:i:i], good[i+2:]...)) // without one of the required options
	}
	for _, args := range bad {
		out.Reset()
		if _, err := parseOptions(args, &out); err == nil || out.Len() == 0 {
			t.Errorf("%q: error %v, message %q", args, err, &out)
		}
	}
	if _, err := parseOptions([]string{"-h"}, &out); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("-h: %v", err)
	}
	for arg, want := range map[string]int{"-h": 0, "--more": 2} {
		if code := run([]string{arg}, nil, parts{}, testLimits, io.Discard); code != want {
			t.Errorf("%s: exit code %d, want %d", arg, code, want)
		}
	}
}

func TestAWorkerThatCannotStart(t *testing.T) {
	broken := errors.New("no such file")
	noTokenizer, noDevice := partsWith(nil), partsWith(nil)
	noTokenizer.tokenizer = func(string) (tokenizer, error) { return nil, broken }
	noDevice.device = func(string) (engine.Device, error) { return nil, broken }
	for _, c := range []struct {
		listen string
		from   parts
		want   string // in the log
	}{
		{"127.0.0.1:7071", partsWith(nil), "reserved"},
		{"127.0.0.1:0", noTokenizer, "the tokenizer"},
		{"127.0.0.1:0", noDevice, "the device socket"},
	} {
		var log bytes.Buffer
		if code := run(goodArgs(c.listen), make(chan os.Signal), c.from, testLimits, &log); code != 1 || !strings.Contains(log.String(), c.want) {
			t.Errorf("%s: exit code %d, log %s", c.want, code, &log)
		}
	}
}
