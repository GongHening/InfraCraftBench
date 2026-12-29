// Package proof is the start-up proof of the salt (DESIGN.md D14, section 7): a fixed canary request is run through
// two paths of the device core under the salt of the daemon and under the public dev salt, and the results are
// compared with each other and with the output of the grader's oracle.
//
// The canary request (id "simaccel-canary/v0"): model sim-1b-v1 with the latency constants of the daemon's model
// table, two sequences with the tag "sys:canary" on a fresh device with the limits of the daemon, one greedy
// and one with temperature 0.7, top_p 0.9, seed 1234. Each has a prompt of 48 tokens (token j is
// 16 + next() mod (vocab_size - 16) with a SplitMix64 generator of state 0xCA11AB1E00000000 + sequence), prefilled in
// two chunks (16 tokens with NO_SAMPLE, then 32), then 24 decode steps; the two sequences share every Step. The
// 25 sampled tokens of each sequence (the one after the prefill and the 24 decodes) are the canary output, the
// tokens of sequence 0 first.
//
// With an adapter release (Params.Lora and LoraVersion, interface 0.2) the same request runs with both sequences bound to
// that adapter, loaded on the scratch device after the model (id "simaccel-canary/v0-lora"): it shows the adapter path of the
// serving device and of the oracle path, and the oracle (simaccel_oracle.canary) computes the same tokens. The start-up proof
// of the daemon runs the request without an adapter and nothing about it changes.
package proof

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"infracraftbench/simaccel/daemon/internal/dev"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
	"infracraftbench/simaccel/daemon/internal/weights"
)

// ID names the canary request; IDLora names the same request with both sequences bound to an adapter release.
const (
	ID     = "simaccel-canary/v0"
	IDLora = "simaccel-canary/v0-lora"
)

// Result is the outcome of the proof.
type Result struct {
	Passed                                  bool
	Digest, DigestDev                       uint64
	ExpectationSupplied, ExpectationMatched bool
	DiffersFromDev, PathsAgree              bool
	Tokens                                  int
	TDoneNs                                 int64
	Detail                                  string
}

// Expectation is the content of --canary-expect-file: the output of the grader's oracle under the run salt. Lora and LoraVersion
// are set, between the id and the digest, in the output of the canary of an adapter release (id IDLora); the start-up proof reads
// only files with the id ID.
type Expectation struct {
	Canary      string   `json:"canary"`
	Lora        string   `json:"lora,omitempty"`
	LoraVersion string   `json:"lora_version,omitempty"`
	Digest      string   `json:"digest,omitempty"`
	Tokens      []uint32 `json:"tokens,omitempty"`
}

// NewExpectation is the output of the canary for the tokens, with the id of the request that made them: IDLora if the request
// had an adapter release (lora and loraVersion non-empty), else ID with no adapter fields.
func NewExpectation(tokens []uint32, lora, loraVersion string) Expectation {
	e := Expectation{Canary: ID, Digest: fmt.Sprintf("%016x", Digest(tokens)), Tokens: tokens}
	if lora != "" {
		e.Canary, e.Lora, e.LoraVersion = IDLora, lora, loraVersion
	}
	return e
}

// LoadExpectation reads the file.
func LoadExpectation(path string) (*Expectation, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var e Expectation
	if err := json.Unmarshal(b, &e); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if e.Canary != ID {
		return nil, fmt.Errorf("%s: canary id %q, this daemon runs %q", path, e.Canary, ID)
	}
	if e.Digest == "" && len(e.Tokens) == 0 {
		return nil, fmt.Errorf("%s: neither digest nor tokens", path)
	}
	return &e, nil
}

// Digest of the canary tokens: the first 8 bytes of the SHA-256 of the tokens as little-endian 32-bit words, read as
// a little-endian 64-bit number.
func Digest(tokens []uint32) uint64 {
	b := make([]byte, 4*len(tokens))
	for i, t := range tokens {
		binary.LittleEndian.PutUint32(b[4*i:], t)
	}
	h := sha256.Sum256(b)
	return binary.LittleEndian.Uint64(h[:8])
}

// Params describe the device to prove.
type Params struct {
	Core    sac.DevConfig // limits and salt of the serving device (the salt is wiped by the caller)
	Vocab   *sac.Vocab
	Models  *dev.ModelTable
	RunSalt bool // the salt is a run salt (not the public one)
	Expect  *Expectation
	// Lora and LoraVersion, both or neither, name an adapter release (interface 0.2): the request then runs with both sequences
	// bound to it. The serving path of Run gives its scratch device a model store with the two releases made for the purpose.
	Lora, LoraVersion string
}

// withLora reports whether the request has an adapter, and checks that the two names go together and obey the grammar.
func (p Params) withLora() (bool, error) {
	if p.Lora == "" && p.LoraVersion == "" {
		return false, nil
	}
	if !sac.NameOK(p.Lora) || !sac.NameOK(p.LoraVersion) {
		return false, errors.New("canary: Lora and LoraVersion go together and are names of 1 to 31 characters of A-Z a-z 0-9 . _ -, the first a letter or a digit")
	}
	return true, nil
}

type driver interface {
	loadModel(spec sac.ModelSpec) (uint32, error)
	loadLora(model uint32, name, version string) (uint32, error)
	alloc(n uint32) ([]uint32, error)
	open(specs []sac.SeqSpec) ([]uint64, error)
	step(in *sac.StepIn) ([]uint32, error)
	close()
}

type oracleDriver struct{ d *sac.Device }

func (o oracleDriver) loadModel(spec sac.ModelSpec) (uint32, error) {
	m, _, e := o.d.LoadModel(spec)
	if e != nil {
		return 0, e
	}
	return m, nil
}
func (o oracleDriver) loadLora(model uint32, name, version string) (uint32, error) {
	l, _, e := o.d.LoadLora(sac.LoraSpec{Model: model, LoraID: name, Version: version, WeightsBytes: dev.AdapterWeightsBytes,
		LoadTimeNs: dev.AdapterLoadTimeNs})
	if e != nil {
		return 0, e
	}
	return l, nil
}
func (o oracleDriver) alloc(n uint32) ([]uint32, error) {
	b, e := o.d.Alloc(n)
	if e != nil {
		return nil, e
	}
	return b, nil
}
func (o oracleDriver) open(specs []sac.SeqSpec) ([]uint64, error) {
	s, e := o.d.OpenSeqs(specs)
	if e != nil {
		return nil, e
	}
	return s, nil
}
func (o oracleDriver) step(in *sac.StepIn) ([]uint32, error) {
	out, e := o.d.Step(in)
	if e != nil {
		return nil, e
	}
	return append([]uint32(nil), out.Token...), nil
}
func (o oracleDriver) close() { o.d.Close() }

type servingDriver struct{ d *dev.Device }

func stErr(s dev.Status) error {
	return fmt.Errorf("code %d reason %d: %s", s.Code, s.Reason, s.Message)
}

func (s servingDriver) loadModel(spec sac.ModelSpec) (uint32, error) {
	r, _ := s.d.Load(context.Background(), spec.ModelID, spec.Version, "")
	if !r.Status.OK() {
		return 0, stErr(r.Status)
	}
	return r.Info.Handle, nil
}
func (s servingDriver) loadLora(model uint32, name, version string) (uint32, error) {
	r, _ := s.d.LoadLora(context.Background(), model, name, version, "")
	if !r.Status.OK() {
		return 0, stErr(r.Status)
	}
	return r.Info.Handle, nil
}
func (s servingDriver) alloc(n uint32) ([]uint32, error) {
	r, _ := s.d.Alloc(context.Background(), n)
	if !r.Status.OK() {
		return nil, stErr(r.Status)
	}
	return r.Blocks, nil
}
func (s servingDriver) open(specs []sac.SeqSpec) ([]uint64, error) {
	r, _ := s.d.OpenSeq(context.Background(), specs)
	if !r.Status.OK() {
		return nil, stErr(r.Status)
	}
	return r.Seqs, nil
}
func (s servingDriver) step(in *sac.StepIn) ([]uint32, error) {
	r, _ := s.d.Step(context.Background(), in)
	if !r.Status.OK() {
		return nil, stErr(r.Status)
	}
	return r.Token, nil
}
func (s servingDriver) close() { s.d.Close() }

type splitmix struct{ s uint64 }

func (g *splitmix) next() uint64 {
	g.s += 0x9E3779B97F4A7C15
	z := g.s
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

// run executes the canary request on a driver and returns the canary output. lora is the adapter release the two sequences are
// bound to, or nil (the canary of the start-up proof).
func run(dr driver, models *dev.ModelTable, vocabSize uint32, lora *[2]string) ([]uint32, error) {
	spec, rc := models.Spec("sim-1b", "v1")
	if rc != sac.OK {
		return nil, errors.New("no sim-1b in the model table")
	}
	model, err := dr.loadModel(spec)
	if err != nil {
		return nil, fmt.Errorf("canary: load: %w", err)
	}
	var adapter uint32
	if lora != nil {
		if adapter, err = dr.loadLora(model, lora[0], lora[1]); err != nil {
			return nil, fmt.Errorf("canary: load adapter: %w", err)
		}
	}
	const m, chunk, decodes, bt = 48, 16, 24, 16
	nb := (m + decodes + bt - 1) / bt
	var prompts [2][]uint32
	for q := 0; q < 2; q++ {
		g := splitmix{0xCA11AB1E00000000 + uint64(q)}
		for j := 0; j < m; j++ {
			prompts[q] = append(prompts[q], 16+uint32(g.next()%uint64(vocabSize-16)))
		}
	}
	blocks, err := dr.alloc(uint32(2 * nb))
	if err != nil {
		return nil, fmt.Errorf("canary: alloc: %w", err)
	}
	seqs, err := dr.open([]sac.SeqSpec{
		{Tag: "sys:canary", Model: model, Lora: adapter},
		{Tag: "sys:canary", Model: model, Lora: adapter, Temperature: 0.7, TopP: 0.9, Seed: 1234},
	})
	if err != nil {
		return nil, fmt.Errorf("canary: open: %w", err)
	}
	var out [2][]uint32
	pf, ns := sac.StepPrefill, sac.StepNoSample
	// chunk 1: 16 tokens, no sampling, the tables are appended
	toks := append(append([]uint32(nil), prompts[0][:chunk]...), prompts[1][:chunk]...)
	app := append(append([]uint32(nil), blocks[:nb]...), blocks[nb:]...)
	_, err = dr.step(&sac.StepIn{Seq: seqs, Flags: []uint32{pf | ns, pf | ns}, Pos: []uint32{0, 0}, NIn: []uint32{chunk, chunk},
		Keep: []uint32{0, 0}, NAppend: []uint32{uint32(nb), uint32(nb)}, InTokens: toks, AppendBlocks: app})
	if err != nil {
		return nil, fmt.Errorf("canary: prefill 1: %w", err)
	}
	// chunk 2: the rest, sampling
	toks = append(append([]uint32(nil), prompts[0][chunk:]...), prompts[1][chunk:]...)
	t, err := dr.step(&sac.StepIn{Seq: seqs, Flags: []uint32{pf, pf}, Pos: []uint32{chunk, chunk}, NIn: []uint32{m - chunk, m - chunk},
		Keep: []uint32{uint32(nb), uint32(nb)}, NAppend: []uint32{0, 0}, InTokens: toks})
	if err != nil {
		return nil, fmt.Errorf("canary: prefill 2: %w", err)
	}
	out[0], out[1] = append(out[0], t[0]), append(out[1], t[1])
	for j := 0; j < decodes; j++ {
		t, err = dr.step(&sac.StepIn{Seq: seqs, Flags: []uint32{0, 0}, Pos: []uint32{uint32(m + j), uint32(m + j)}, NIn: []uint32{1, 1},
			Keep: []uint32{uint32(nb), uint32(nb)}, NAppend: []uint32{0, 0}, InTokens: []uint32{out[0][j], out[1][j]}})
		if err != nil {
			return nil, fmt.Errorf("canary: decode %d: %w", j, err)
		}
		out[0], out[1] = append(out[0], t[0]), append(out[1], t[1])
	}
	return append(out[0], out[1]...), nil
}

// canaryCore is the configuration of the scratch devices: the salt of the daemon, and everything else as a default
// device (the canary request is the same whatever limits, block size or memory the serving device has).
func canaryCore(p Params, forcePublic bool) sac.DevConfig {
	c := sac.DefaultConfig()
	c.DeviceIndex = p.Core.DeviceIndex
	c.PublicSalt, c.Salt = p.Core.PublicSalt, p.Core.Salt
	if forcePublic {
		c.PublicSalt, c.Salt = true, [16]byte{}
	}
	return c
}

func newCore(p Params, forcePublic bool) (*sac.Device, error) {
	c := canaryCore(p, forcePublic)
	d, e := sac.NewDevice(c, p.Vocab)
	c.Salt = [16]byte{}
	if e != nil {
		return nil, e
	}
	return d, nil
}

// Oracle runs the canary on the oracle path (sac_dev_step) under the salt in p.Core, or under the public dev salt if
// forcePublic is set, and returns the canary output. It is what the grader's side computes.
func Oracle(p Params, forcePublic bool) ([]uint32, error) {
	with, err := p.withLora()
	if err != nil {
		return nil, err
	}
	d, err := newCore(p, forcePublic)
	if err != nil {
		return nil, err
	}
	dr := oracleDriver{d}
	defer dr.close()
	return run(dr, p.Models, p.Vocab.Size(), p.loraRef(with))
}

func (p Params) loraRef(with bool) *[2]string {
	if !with {
		return nil
	}
	return &[2]string{p.Lora, p.LoraVersion}
}

func serving(p Params) ([]uint32, error) {
	with, err := p.withLora()
	if err != nil {
		return nil, err
	}
	c := canaryCore(p, false)
	cfg := dev.Config{Core: c, Vocab: p.Vocab, MaxQueuedCalls: 16, NoWait: true, Models: p.Models}
	if with {
		// The serving device loads an adapter only from a store that has its release (and the model's): a scratch store of
		// files of 1/2^20 of the real size, made for this call and removed after it.
		store, remove, err := scratchStore(p.Models, p.Lora, p.LoraVersion)
		if err != nil {
			return nil, err
		}
		defer remove()
		cfg.Store = store
	}
	d, err := dev.New(cfg)
	c.Salt, cfg.Core.Salt = [16]byte{}, [16]byte{}
	if err != nil {
		return nil, err
	}
	dr := servingDriver{d}
	defer dr.close()
	return run(dr, p.Models, p.Vocab.Size(), p.loraRef(with))
}

// scratchStore makes a model store in a temporary directory with the release sim-1b-v1 and the adapter release of the canary.
func scratchStore(models *dev.ModelTable, lora, loraVersion string) (*weights.Store, func(), error) {
	spec, rc := models.Spec("sim-1b", "v1")
	if rc != sac.OK {
		return nil, nil, errors.New("no sim-1b in the model table")
	}
	dir, err := os.MkdirTemp("", "simaccel-canary-")
	if err != nil {
		return nil, nil, err
	}
	remove := func() { _ = os.RemoveAll(dir) }
	const scale = 1 << 20
	if _, err := weights.Create(dir, "sim-1b", "v1", spec.WeightsBytes, scale, 1); err != nil {
		remove()
		return nil, nil, err
	}
	if _, err := weights.CreateAdapter(dir, lora, loraVersion, "sim-1b-v1", dev.AdapterWeightsBytes, scale, 1); err != nil {
		remove()
		return nil, nil, err
	}
	st, err := weights.Open(dir)
	if err != nil {
		remove()
		return nil, nil, err
	}
	return st, remove, nil
}

func equal(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Run executes the proof.
func Run(p Params) Result {
	var r Result
	var notes []string
	tokens, err := Oracle(p, false)
	if err != nil {
		r.Detail = "oracle path under the salt of the daemon: " + err.Error()
		return r
	}
	devTokens, err := Oracle(p, true)
	if err != nil {
		r.Detail = "oracle path under the dev salt: " + err.Error()
		return r
	}
	srv, err := serving(p)
	if err != nil {
		r.Detail = "serving path: " + err.Error()
		return r
	}
	r.Tokens = len(tokens)
	r.Digest, r.DigestDev = Digest(tokens), Digest(devTokens)
	r.PathsAgree = equal(tokens, srv)
	r.DiffersFromDev = !equal(tokens, devTokens)
	if !r.PathsAgree {
		notes = append(notes, "the serving path and the oracle path disagree")
	}
	if p.RunSalt && !r.DiffersFromDev {
		notes = append(notes, "the run salt gives the same output as the public dev salt")
	}
	if !p.RunSalt && r.DiffersFromDev {
		notes = append(notes, "the dev salt gives another output than the oracle path with the dev salt")
	}
	r.ExpectationMatched = true
	if p.Expect != nil {
		r.ExpectationSupplied = true
		switch {
		case p.Expect.Digest != "":
			want, err := hex.DecodeString(strings.TrimSpace(p.Expect.Digest))
			if err != nil || len(want) != 8 || binary.BigEndian.Uint64(want) != r.Digest {
				r.ExpectationMatched = false
			}
		default:
			r.ExpectationMatched = equal(p.Expect.Tokens, tokens)
		}
		if !r.ExpectationMatched {
			notes = append(notes, "the output does not match the expectation of the grader's oracle")
		}
	} else if p.RunSalt {
		r.ExpectationMatched = false
		notes = append(notes, "a run salt needs --canary-expect-file")
	}
	r.Passed = len(notes) == 0
	r.TDoneNs = timing.Now()
	if r.Passed {
		r.Detail = fmt.Sprintf("%d tokens, digest %016x", r.Tokens, r.Digest)
	} else {
		r.Detail = strings.Join(notes, "; ")
	}
	return r
}
