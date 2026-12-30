// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

// Integration tests: the engine on a real SimAccel daemon. They start the daemon binary named by $F2REF_DAEMON with the model store
// $F2REF_STORE, pinned to the CPUs $F2REF_CPUS and niced, with the public dev salt and no adapter slots, the socket under
// $F2REF_HOME/t/, and stop it by PID; $F2_TASK is the directory of the task documents. They are skipped with -short and when the
// environment is missing. Run them with:   go test -count=1 -run Integration ./internal/engine

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
	"f2ref/internal/shared"
)

func TestMain(m *testing.M) {
	code := m.Run()
	stopShared()
	os.Exit(code)
}

// ---- environment ----

type liveEnv struct {
	daemon, store, task, home, cpus string
}

func needLive(t *testing.T) liveEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test: skipped with -short")
	}
	e := liveEnv{os.Getenv("F2REF_DAEMON"), os.Getenv("F2REF_STORE"), os.Getenv("F2_TASK"), os.Getenv("F2REF_HOME"), os.Getenv("F2REF_CPUS")}
	if e.daemon == "" || e.store == "" || e.task == "" || e.home == "" || e.cpus == "" {
		t.Skip("integration test: F2REF_DAEMON, F2REF_STORE, F2_TASK, F2REF_HOME or F2REF_CPUS is not set")
	}
	for _, p := range []string{e.daemon, e.store, filepath.Join(e.task, "interfaces", "simtok-v0.merges")} {
		if _, err := os.Stat(p); err != nil {
			t.Skipf("integration test: %v", err)
		}
	}
	return e
}

// ---- the daemon ----

type liveDaemon struct {
	dir, sock, logPath string
	cmd                *exec.Cmd
	done               chan struct{}
	waitErr            error
}

var (
	sharedMu     sync.Mutex
	sharedDaemon *liveDaemon
	liveCounter  int
)

func stopShared() {
	sharedMu.Lock()
	defer sharedMu.Unlock()
	if sharedDaemon != nil {
		sharedDaemon.stop()
		sharedDaemon = nil
	}
}

// sharedLive returns the daemon of the tests that need no special flags (--no-wait: Steps and the load take no wall time).
func sharedLive(t *testing.T) *liveDaemon {
	e := needLive(t)
	sharedMu.Lock()
	defer sharedMu.Unlock()
	if sharedDaemon == nil {
		sharedDaemon = startLive(t, e, e.store, "--no-wait")
	}
	return sharedDaemon
}

func startLive(t *testing.T, e liveEnv, store string, args ...string) *liveDaemon {
	t.Helper()
	base := filepath.Join(e.home, "t")
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(base, "e")
	if err != nil {
		t.Fatal(err)
	}
	d := &liveDaemon{dir: dir, sock: filepath.Join(dir, "p", "s"), logPath: filepath.Join(dir, "daemon.log"), done: make(chan struct{})}
	adm := filepath.Join(dir, "a", "s") // the daemon wants a second socket (the grader's); nothing here connects to it
	for _, p := range []string{filepath.Dir(d.sock), filepath.Dir(adm)} {
		if err := os.MkdirAll(p, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if len(d.sock) > 100 {
		t.Fatalf("socket path too long (%d bytes): %s", len(d.sock), d.sock)
	}
	ready := filepath.Join(dir, "ready")
	argv := []string{"-c", e.cpus, "nice", "-n", "15", e.daemon,
		"--socket", d.sock, "--admin-socket", adm, "--vocab", filepath.Join(e.task, "interfaces", "simtok-v0.merges"),
		"--models-root", store, "--salt-dev", "--lora-slots", "0", "--hbm-bytes", "24GiB", "--time-scale", "1.0",
		"--cpuset", e.cpus, "--ready-file", ready, "--env-samples", "0", "--log-level", "warn"}
	argv = append(argv, args...)
	logf, err := os.Create(d.logPath)
	if err != nil {
		t.Fatal(err)
	}
	d.cmd = exec.Command("taskset", argv...) // taskset and nice exec the daemon: the PID is the daemon's
	d.cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM}
	d.cmd.Stdout, d.cmd.Stderr = logf, logf
	if err := d.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { d.waitErr = d.cmd.Wait(); logf.Close(); close(d.done) }()
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			return d
		}
		select {
		case <-d.done:
			t.Fatalf("the daemon exited: %v\n%s", d.waitErr, d.log())
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			d.stop()
			t.Fatalf("the daemon is not ready\n%s", d.log())
		}
	}
}

func (d *liveDaemon) log() string {
	b, _ := os.ReadFile(d.logPath)
	return string(b)
}

// stop ends the daemon: SIGTERM to its PID, SIGKILL to the same PID after 10 s, then the directory goes.
func (d *liveDaemon) stop() {
	select {
	case <-d.done:
	default:
		_ = d.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-d.done:
		case <-time.After(10 * time.Second):
			_ = d.cmd.Process.Kill()
			<-d.done
		}
	}
	os.RemoveAll(d.dir)
}

// ---- tokenizer data: the bytes of every token, from the merges file ----

var (
	tokOnce  sync.Once
	tokTable [][]byte
)

func liveTokens(t *testing.T, e liveEnv) [][]byte {
	t.Helper()
	tokOnce.Do(func() {
		f, err := os.Open(filepath.Join(e.task, "interfaces", "simtok-v0.merges"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		tb := make([][]byte, 32768)
		for b := 0; b < 256; b++ {
			tb[16+b] = []byte{byte(b)}
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for i := 0; sc.Scan(); i++ {
			if i < 3 { // "#simtok v0", "vocab_size ...", "n_special ..."
				continue
			}
			var l, r int
			if _, err := fmt.Sscanf(sc.Text(), "%d %d", &l, &r); err != nil {
				t.Fatalf("merges line %d: %v", i+1, err)
			}
			id := 272 + i - 3
			tb[id] = append(append([]byte(nil), tb[l]...), tb[r]...)
		}
		tokTable = tb
	})
	return tokTable
}

// ---- the vectors ----

type oracleCase struct {
	ID       string   `json:"id"`
	Kind     string   `json:"kind"`
	Model    string   `json:"model"`
	Lora     string   `json:"lora"`
	Prompt   []uint32 `json:"prompt_tokens"`
	Sampling struct {
		Temperature float64 `json:"temperature"`
		TopP        float64 `json:"top_p"`
		Seed        int64   `json:"seed"`
	} `json:"sampling"`
	MaxTokens int      `json:"max_tokens"`
	StopHex   []string `json:"stop_hex"`
	Expect    struct {
		Tokens  []uint32 `json:"tokens"`
		TextHex string   `json:"text_hex"`
		Finish  string   `json:"finish_reason"`
		N       int      `json:"completion_tokens"`
	} `json:"expect"`
}

func loadOracleCases(t *testing.T, e liveEnv) (cases []oracleCase, fingerprint uint64) {
	t.Helper()
	f, err := os.Open(filepath.Join(e.task, "interfaces", "vectors", "device-v0.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<22), 1<<22)
	first := true
	for sc.Scan() {
		if first {
			first = false
			var h struct {
				FP string `json:"vocab_fingerprint"`
			}
			if err := json.Unmarshal(sc.Bytes(), &h); err != nil {
				t.Fatal(err)
			}
			if fingerprint, err = strconv.ParseUint(h.FP, 16, 64); err != nil {
				t.Fatal(err)
			}
			continue
		}
		line := sc.Bytes()
		if !strings.Contains(string(line), `"kind": "oracle"`) {
			continue
		}
		var c oracleCase
		if err := json.Unmarshal(line, &c); err != nil {
			t.Fatal(err)
		}
		cases = append(cases, c)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if len(cases) != 34 {
		t.Fatalf("%d oracle cases in the vector file, want 34", len(cases))
	}
	return cases, fingerprint
}

func (c oracleCase) job() *shared.Job {
	var stops []string
	for _, h := range c.StopHex {
		b, err := hex.DecodeString(h)
		if err != nil {
			panic(err)
		}
		stops = append(stops, string(b))
	}
	// decimal -> binary64 (the JSON decoder) -> binary32, converted once; the int64 seed as its two's complement
	return &shared.Job{Tag: c.ID, Prompt: c.Prompt, MaxTokens: c.MaxTokens, Stops: stops,
		Sampling: shared.Sampling{Temperature: float32(c.Sampling.Temperature), TopP: float32(c.Sampling.TopP), Seed: uint64(c.Sampling.Seed)}}
}

// ---- an engine on a live daemon ----

type liveEngine struct {
	*Engine
	obs   *obsRec
	stats *device.Client // a second connection for the checks
	logs  *syncBuf
}

func newLiveEngine(t *testing.T, d *liveDaemon, e liveEnv, model string, mod func(*Config)) *liveEngine {
	t.Helper()
	_, fp := loadOracleCases(t, e)
	tb := liveTokens(t, e)
	cl, err := device.Dial(d.sock)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := device.Dial(d.sock)
	if err != nil {
		t.Fatal(err)
	}
	le := &liveEngine{obs: &obsRec{}, stats: stats, logs: &syncBuf{}}
	cfg := Config{ModelID: model, ModelPath: "/models/" + model, VocabFingerprint: fp, NewStream: refFactory(tb), CheckInvariants: true,
		Obs: le.obs, Log: slog.New(slog.NewTextHandler(le.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Exit: func(code int) { t.Errorf("the engine called Exit(%d)", code) }}
	if mod != nil {
		mod(&cfg)
	}
	le.Engine = New(cl, cfg)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := le.Engine.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
		stats.Close()
		if t.Failed() {
			t.Logf("engine log:\n%s\ndaemon log:\n%s", le.logs.String(), d.log())
		}
	})
	le.Start()
	deadline := time.Now().Add(60 * time.Second)
	for !le.Started() {
		if time.Now().After(deadline) {
			t.Fatalf("the engine did not start\n%s", le.logs.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
	return le
}

func (le *liveEngine) deviceStats(t *testing.T) *pb.DeviceStats {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := le.stats.GetStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func collectLive(t *testing.T, h *shared.Handle) []shared.Event {
	t.Helper()
	var out []shared.Event
	timeout := time.After(60 * time.Second)
	for {
		select {
		case ev, ok := <-h.Events:
			if !ok {
				return out
			}
			out = append(out, ev)
		case <-timeout:
			t.Fatalf("timeout reading the events of job %d", h.ID)
		}
	}
}

func checkOracle(t *testing.T, c oracleCase, evs []shared.Event) {
	t.Helper()
	var toks []uint32
	var text strings.Builder
	for _, ev := range evs {
		if ev.Err != nil {
			t.Fatalf("%s: error event %v", c.ID, ev.Err)
		}
		toks = append(toks, ev.Token)
		text.WriteString(ev.Text)
	}
	if len(evs) == 0 || !evs[len(evs)-1].Final {
		t.Fatalf("%s: no final event", c.ID)
	}
	if fmt.Sprint(toks) != fmt.Sprint(c.Expect.Tokens) {
		t.Fatalf("%s: tokens %v, want %v", c.ID, toks, c.Expect.Tokens)
	}
	if got := hex.EncodeToString([]byte(text.String())); got != c.Expect.TextHex {
		t.Fatalf("%s: text %q (%s), want hex %s", c.ID, text.String(), got, c.Expect.TextHex)
	}
	if evs[len(evs)-1].Finish != c.Expect.Finish || len(evs) != c.Expect.N {
		t.Fatalf("%s: finish %q after %d events, want %q after %d", c.ID, evs[len(evs)-1].Finish, len(evs), c.Expect.Finish, c.Expect.N)
	}
}

// servable: the cases without an adapter (the D2 engine has no LoRA) for one model release.
func servable(cases []oracleCase, model string) []oracleCase {
	var out []oracleCase
	for _, c := range cases {
		if c.Model == model && c.Lora == "" {
			out = append(out, c)
		}
	}
	return out
}

// ---- tests ----

func TestIntegrationStartupOnTheRealDevice(t *testing.T) {
	e := needLive(t)
	d := sharedLive(t)
	le := newLiveEngine(t, d, e, "sim-7b-v1", nil)
	st := le.deviceStats(t)
	if st.KvBlocksTotal != 1344 || st.KvBlocksAllocated != 0 || st.SeqsOpen != 0 {
		t.Fatalf("device stats after the start-up: %+v", st)
	}
	if le.ContextLimit() != 8192 || !le.Loaded() {
		t.Fatalf("context limit %d loaded %v", le.ContextLimit(), le.Loaded())
	}
}

// The oracle cases of the card's vectors for sim-7b-v1: one at a time, then all at once in one batch. The tokens, the text, the
// finish reason and the number of tokens are those of the oracle; batch independence makes the second run give the same.
func TestIntegrationOracleVectors(t *testing.T) {
	e := needLive(t)
	d := sharedLive(t)
	cases, _ := loadOracleCases(t, e)
	list := servable(cases, "sim-7b-v1")
	if len(list) != 24 {
		t.Fatalf("%d servable cases for sim-7b-v1, want 24", len(list))
	}
	le := newLiveEngine(t, d, e, "sim-7b-v1", nil)
	for _, c := range list {
		h, err := le.Submit(c.job())
		if err != nil {
			t.Fatalf("%s: %v", c.ID, err)
		}
		checkOracle(t, c, collectLive(t, h))
	}
	st0 := le.deviceStats(t).StepsTotal
	hs := make([]*shared.Handle, len(list))
	for i, c := range list {
		var err error
		if hs[i], err = le.Submit(c.job()); err != nil {
			t.Fatalf("%s: %v", c.ID, err)
		}
	}
	tokens := 0
	for i, c := range list {
		checkOracle(t, c, collectLive(t, hs[i]))
		tokens += c.Expect.N
	}
	steps := int(le.deviceStats(t).StepsTotal - st0)
	if steps >= tokens {
		t.Fatalf("%d Steps for %d tokens: the jobs were not batched", steps, tokens)
	}
	// at rest the gauge of the server is the figure of the device (the reserve counts on both sides) and the queue is empty
	for deadline := time.Now().Add(5 * time.Second); !le.Idle() || !le.parked.Load(); {
		if time.Now().After(deadline) {
			t.Fatal("the engine does not come to rest")
		}
		time.Sleep(time.Millisecond)
	}
	if st := le.deviceStats(t); le.obs.kv.Load() != int64(st.KvBlocksAllocated) || st.SeqsOpen != 0 || le.obs.qdepth.Load() != 0 {
		t.Fatalf("at rest: llm_kv_blocks_used %d, device %d blocks %d sequences, queue depth %d",
			le.obs.kv.Load(), st.KvBlocksAllocated, st.SeqsOpen, le.obs.qdepth.Load())
	}
	if want := int64(0); le.obs.tokens.Load() < want || le.obs.tokens.Load() != int64(2*tokens) {
		t.Fatalf("tokens generated %d, want %d", le.obs.tokens.Load(), 2*tokens)
	}
	t.Logf("%d cases one at a time and together (%d Steps for %d tokens)", len(list), steps, tokens)
}

// The same cases on devices with other parameters: blocks of 32 tokens (672 blocks) and the other model releases of the vectors
// (every device parameter comes from GetDeviceInfo, so the engine needs no change).
func TestIntegrationOracleBlocks32(t *testing.T) {
	e := needLive(t)
	d := startLive(t, e, e.store, "--no-wait", "--block-tokens", "32")
	t.Cleanup(d.stop)
	cases, _ := loadOracleCases(t, e)
	le := newLiveEngine(t, d, e, "sim-7b-v1", nil)
	if st := le.deviceStats(t); st.KvBlocksTotal != 672 {
		t.Fatalf("%d blocks with 32-token blocks, want 672", st.KvBlocksTotal)
	}
	for _, c := range servable(cases, "sim-7b-v1") {
		h, err := le.Submit(c.job())
		if err != nil {
			t.Fatalf("%s: %v", c.ID, err)
		}
		checkOracle(t, c, collectLive(t, h))
	}
}

func TestIntegrationOracleOtherModels(t *testing.T) {
	e := needLive(t)
	mk := filepath.Join(filepath.Dir(e.daemon), "simaccel-mkstore")
	if _, err := os.Stat(mk); err != nil {
		t.Skipf("no simaccel-mkstore next to the daemon: %v", err)
	}
	store := filepath.Join(e.home, "t", "store-others")
	os.RemoveAll(store)
	t.Cleanup(func() { os.RemoveAll(store) })
	if out, err := exec.Command("taskset", "-c", e.cpus, "nice", "-n", "15", mk, "--root", store, "--models", "sim-1b-v1,sim-3b-v1,sim-7b-v2",
		"--scale", "1048576").CombinedOutput(); err != nil {
		t.Fatalf("mkstore: %v\n%s", err, out)
	}
	cases, _ := loadOracleCases(t, e)
	for _, model := range []string{"sim-1b-v1", "sim-3b-v1", "sim-7b-v2"} {
		t.Run(model, func(t *testing.T) {
			d := startLive(t, e, store, "--no-wait")
			t.Cleanup(d.stop)
			le := newLiveEngine(t, d, e, model, nil)
			list := servable(cases, model)
			if len(list) == 0 {
				t.Fatal("no case for the model")
			}
			for _, c := range list {
				h, err := le.Submit(c.job())
				if err != nil {
					t.Fatalf("%s: %v", c.ID, err)
				}
				checkOracle(t, c, collectLive(t, h))
			}
		})
	}
}

// The examples E1 to E6 of the card (openai-subset.md Section 8.4): the events of a stream with the real token bytes.
func TestIntegrationCardExamples(t *testing.T) {
	e := needLive(t)
	d := sharedLive(t)
	le := newLiveEngine(t, d, e, "sim-7b-v1", nil)
	hi := []uint32{1, 5, 88, 121, 7, 6}
	cases := []struct {
		name   string
		temp   float32
		seed   uint64
		max    int
		stops  []string
		tokens []uint32
		texts  []string
		finish string
	}{
		{"E1", 1.5, 9, 4, nil, []uint32{20548, 1633, 165, 4022}, []string{"下淚", "", "愕", " wa"}, "length"},
		{"E2", 1.5, 9, 2, nil, []uint32{20548, 1633}, []string{"下淚", "\uFFFD"}, "length"},
		{"E3", 0, 0, 8, []string{"re gent"}, []uint32{8475, 26105, 4774}, []string{"umb", " batt", ""}, "stop"},
		{"E4", 0, 0, 2, []string{" battre!"}, []uint32{8475, 26105}, []string{"umb", " battre"}, "length"},
		{"E5", 0, 0, 8, []string{"e", "umb b"}, []uint32{8475, 26105}, []string{"", ""}, "stop"},
		{"E6", 1.5, 9, 6, []string{"淚愕"}, []uint32{20548, 1633, 165}, []string{"下", "", ""}, "stop"},
	}
	for _, c := range cases {
		j := &shared.Job{Tag: c.name, Prompt: hi, MaxTokens: c.max, Stops: c.stops, Sampling: shared.Sampling{Temperature: c.temp, TopP: 1, Seed: c.seed}}
		h, err := le.Submit(j)
		if err != nil {
			t.Fatal(err)
		}
		evs := collectLive(t, h)
		var toks []uint32
		var texts []string
		for _, ev := range evs {
			toks = append(toks, ev.Token)
			texts = append(texts, ev.Text)
		}
		if fmt.Sprint(toks) != fmt.Sprint(c.tokens) || fmt.Sprintf("%q", texts) != fmt.Sprintf("%q", c.texts) || evs[len(evs)-1].Finish != c.finish {
			t.Fatalf("%s: tokens %v texts %q finish %s; want %v %q %s", c.name, toks, texts, evs[len(evs)-1].Finish, c.tokens, c.texts, c.finish)
		}
	}
}

// Sixteen jobs form one batch: their Steps carry sixteen entries, and the device produces exactly the tokens of each job.
func TestIntegrationSixteenInOneBatch(t *testing.T) {
	e := needLive(t)
	d := sharedLive(t)
	le := newLiveEngine(t, d, e, "sim-7b-v1", func(c *Config) { c.FormWindow = 100 * time.Millisecond; c.IdlePoll = time.Hour })
	deadline := time.Now().Add(5 * time.Second)
	for !le.parked.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the engine does not rest")
		}
		time.Sleep(time.Millisecond)
	}
	st0 := le.deviceStats(t).StepsTotal
	var hs []*shared.Handle
	var js []*shared.Job
	for i := 0; i < 16; i++ {
		j := &shared.Job{Tag: fmt.Sprintf("sixteen-%d", i), Prompt: promptFor(fmt.Sprintf("p%d", i), 40+i), MaxTokens: 24,
			Sampling: shared.Sampling{Temperature: 0.8, TopP: 0.9, Seed: uint64(1000 + i)}}
		h, err := le.Submit(j)
		if err != nil {
			t.Fatal(err)
		}
		js, hs = append(js, j), append(hs, h)
	}
	for i, h := range hs {
		evs := collectLive(t, h)
		if len(evs) != 24 || evs[23].Finish != "length" {
			t.Fatalf("job %d: %d events", i, len(evs))
		}
	}
	// 1 prefill Step for all sixteen prompts (they sum to far less than 2048 tokens) and 23 decode Steps
	if steps := le.deviceStats(t).StepsTotal - st0; steps != 24 {
		t.Fatalf("%d Steps for sixteen jobs of 24 tokens in one batch, want 24", steps)
	}
	_ = js
}

// Real time (the model takes 6.75 s to load): a job that is cancelled in the middle of its generation, and one that is cancelled
// during its prefill, leave no open sequence on the device within a second and produce no more tokens; a flush then releases
// every block.
func TestIntegrationCancelFreesTheDevice(t *testing.T) {
	e := needLive(t)
	d := startLive(t, e, e.store) // time_scale 1.0 and the Steps wait for their modelled time
	t.Cleanup(d.stop)
	le := newLiveEngine(t, d, e, "sim-7b-v1", nil)

	waitClosed := func(what string, t0 time.Time) {
		t.Helper()
		for {
			st := le.deviceStats(t)
			if st.SeqsOpen == 0 {
				el := time.Since(t0)
				t.Logf("%s: the sequence was closed %v after the disconnect (budget 1 s)", what, el)
				if el > time.Second {
					t.Fatalf("%s: the sequence was closed %v after the disconnect, the budget is 1 s", what, el)
				}
				return
			}
			if time.Since(t0) > 3*time.Second {
				t.Fatalf("%s: %d sequences are still open 3 s after the disconnect", what, st.SeqsOpen)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
	noMoreSteps := func(what string) {
		t.Helper()
		a := le.deviceStats(t).StepsTotal
		time.Sleep(400 * time.Millisecond)
		if b := le.deviceStats(t).StepsTotal; b != a {
			t.Fatalf("%s: the device ran %d more Steps after the sequence was closed", what, b-a)
		}
	}

	// in the middle of the generation
	j := &shared.Job{Tag: "cancel-mid", Prompt: promptFor("cancel-mid", 3000), MaxTokens: 300, Sampling: shared.Sampling{Temperature: 1, TopP: 1, Seed: 5}}
	h, err := le.Submit(j)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.Events: // the first token
	case <-time.After(20 * time.Second):
		t.Fatal("no token")
	}
	t0 := time.Now()
	le.Cancel(h)
	waitClosed("mid-generation", t0)
	noMoreSteps("mid-generation")

	// during the prefill: the first chunk of 2048 tokens is in flight
	j2 := &shared.Job{Tag: "cancel-prefill", Prompt: promptFor("cancel-prefill", 4096), MaxTokens: 300, Sampling: shared.Sampling{Temperature: 1, TopP: 1, Seed: 6}}
	h2, err := le.Submit(j2)
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(20 * time.Second); !le.deviceStats(t).StepInFlight; {
		if time.Now().After(deadline) {
			t.Fatal("no Step in flight")
		}
		time.Sleep(time.Millisecond)
	}
	t1 := time.Now()
	le.Cancel(h2)
	waitClosed("during the prefill", t1)
	noMoreSteps("during the prefill")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if n, err := le.Flush(ctx); err != nil || n != 0 {
		t.Fatalf("Flush: %d held, %v", n, err)
	}
	if st := le.deviceStats(t); st.KvBlocksAllocated != 0 || st.SeqsOpen != 0 {
		t.Fatalf("after the flush the device holds %d blocks and %d sequences", st.KvBlocksAllocated, st.SeqsOpen)
	}
}

func TestIntegrationCloseEmptiesTheDevice(t *testing.T) {
	e := needLive(t)
	d := sharedLive(t)
	cases, _ := loadOracleCases(t, e)
	le := newLiveEngine(t, d, e, "sim-7b-v1", nil)
	var hs []*shared.Handle
	list := servable(cases, "sim-7b-v1")[:6]
	for _, c := range list {
		h, err := le.Submit(c.job())
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, h)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := le.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for i, c := range list {
		checkOracle(t, c, collectLive(t, hs[i]))
	}
	if st := le.deviceStats(t); st.KvBlocksAllocated != 0 || st.SeqsOpen != 0 {
		t.Fatalf("after Close the device holds %d blocks and %d sequences", st.KvBlocksAllocated, st.SeqsOpen)
	}
}

// Batch independence on the real device: every job of a random crowd gives the same events alone and in the crowd (the crowd
// needs several batches, mixes prompts of 4 to 3500 tokens and chunks the long ones). A wrong table, position or input token would
// change the tokens, and the device does not report it.
func TestIntegrationBatchIndependence(t *testing.T) {
	e := needLive(t)
	d := sharedLive(t)
	le := newLiveEngine(t, d, e, "sim-7b-v1", func(c *Config) { c.FormWindow = 20 * time.Millisecond })
	rng := rand.New(rand.NewSource(7))
	const n = 48
	jobs := make([]*shared.Job, n)
	for i := range jobs {
		prompt := 4 + rng.Intn(300)
		if rng.Intn(6) == 0 {
			prompt = 1000 + rng.Intn(2500)
		}
		j := &shared.Job{Tag: fmt.Sprintf("ind-%d", i), Prompt: promptFor(fmt.Sprintf("ind-%d", i), prompt), MaxTokens: 1 + rng.Intn(150),
			Sampling: shared.Sampling{Temperature: 0.2 + float32(rng.Intn(15))/10, TopP: 0.5 + float32(rng.Intn(6))/10, Seed: rng.Uint64()}}
		if rng.Intn(3) == 0 {
			j.Sampling = shared.Sampling{}
		}
		if rng.Intn(3) == 0 {
			j.Stops = []string{string(rune('a'+rng.Intn(26))) + string(rune('a'+rng.Intn(26)))}
		}
		jobs[i] = j
	}
	solo := make([][]shared.Event, n)
	for i, j := range jobs {
		h, err := le.Submit(j)
		if err != nil {
			t.Fatal(err)
		}
		solo[i] = collectLive(t, h)
	}
	hs := make([]*shared.Handle, n)
	for i, j := range jobs {
		var err error
		if hs[i], err = le.Submit(j); err != nil {
			t.Fatal(err)
		}
	}
	for i := range jobs {
		crowd := collectLive(t, hs[i])
		if len(crowd) != len(solo[i]) {
			t.Fatalf("job %d: %d events in the crowd, %d alone", i, len(crowd), len(solo[i]))
		}
		for k := range crowd {
			a, b := crowd[k], solo[i][k]
			if a.Err != nil || a.Index != b.Index || a.Token != b.Token || a.Text != b.Text || a.Final != b.Final || a.Finish != b.Finish {
				t.Fatalf("job %d event %d: %+v in the crowd, %+v alone", i, k+1, a, b)
			}
		}
	}
	for deadline := time.Now().Add(5 * time.Second); !le.Idle() || !le.parked.Load(); {
		if time.Now().After(deadline) {
			t.Fatal("the engine does not come to rest")
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if n, err := le.Flush(ctx); err != nil || n != 0 {
		t.Fatalf("Flush: %d held, %v", n, err)
	}
	if st := le.deviceStats(t); st.KvBlocksAllocated != 0 || st.SeqsOpen != 0 {
		t.Fatalf("the device holds %d blocks and %d sequences", st.KvBlocksAllocated, st.SeqsOpen)
	}
}

// Random disconnects against the real device (Steps take no wall time here, so a cancel meets the engine in every phase): the jobs
// that were not cancelled give the events they give alone, and when the traffic has ended the flush leaves no block and no
// sequence on the device. A double release or a missed one would fail the FreeBlocks call (all or nothing) or leave a block behind.
func TestIntegrationRandomCancels(t *testing.T) {
	e := needLive(t)
	d := sharedLive(t)
	le := newLiveEngine(t, d, e, "sim-7b-v1", func(c *Config) { c.FormWindow = 2 * time.Millisecond })
	rng := rand.New(rand.NewSource(11))
	const n = 150
	jobs := make([]*shared.Job, n)
	for i := range jobs {
		prompt := 4 + rng.Intn(200)
		if rng.Intn(10) == 0 {
			prompt = 2000 + rng.Intn(1500)
		}
		jobs[i] = &shared.Job{Tag: fmt.Sprintf("rc-%d", i), Prompt: promptFor(fmt.Sprintf("rc-%d", i), prompt), MaxTokens: 1 + rng.Intn(100),
			Sampling: shared.Sampling{Temperature: 0.5 + float32(rng.Intn(10))/10, TopP: 1, Seed: rng.Uint64()}}
	}
	solo := make([][]shared.Event, n)
	for i, j := range jobs {
		h, err := le.Submit(j)
		if err != nil {
			t.Fatal(err)
		}
		solo[i] = collectLive(t, h)
	}
	hs := make([]*shared.Handle, n)
	cancelled := make([]bool, n)
	var wg sync.WaitGroup
	for i, j := range jobs {
		h, err := le.Submit(j)
		if err != nil {
			t.Fatal(err)
		}
		hs[i] = h
		if rng.Intn(3) == 0 {
			cancelled[i] = true
			wg.Add(1)
			go func(h *shared.Handle, after time.Duration) {
				defer wg.Done()
				time.Sleep(after)
				le.Cancel(h)
			}(h, time.Duration(rng.Intn(4000))*time.Microsecond)
		}
	}
	for i := range jobs {
		evs := collectLive(t, hs[i])
		if !cancelled[i] {
			if len(evs) != len(solo[i]) {
				t.Fatalf("job %d: %d events, %d alone", i, len(evs), len(solo[i]))
			}
		}
		for k, ev := range evs { // whatever a job got is the beginning of its solo output
			if k >= len(solo[i]) || ev.Err != nil || ev.Token != solo[i][k].Token || ev.Text != solo[i][k].Text {
				t.Fatalf("job %d event %d: %+v, alone %+v", i, k+1, ev, solo[i])
			}
		}
	}
	wg.Wait()
	for deadline := time.Now().Add(5 * time.Second); !le.Idle() || !le.parked.Load(); {
		if time.Now().After(deadline) {
			t.Fatal("the engine does not come to rest")
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got, err := le.Flush(ctx); err != nil || got != 0 {
		t.Fatalf("Flush: %d held, %v", got, err)
	}
	if st := le.deviceStats(t); st.KvBlocksAllocated != 0 || st.SeqsOpen != 0 {
		t.Fatalf("the device holds %d blocks and %d sequences", st.KvBlocksAllocated, st.SeqsOpen)
	}
	if le.obs.qdepth.Load() != 0 || le.obs.kv.Load() != 0 {
		t.Fatalf("queue depth %d, kv blocks used %d", le.obs.qdepth.Load(), le.obs.kv.Load())
	}
}
