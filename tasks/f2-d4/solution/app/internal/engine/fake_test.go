// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
	"f2ref/internal/shared"
)

// fakeDev is a SimAccel device in memory: the calls the engine makes, with the semantics of the card and strict about what the real
// device checks (columns, flags, positions, blocks, tables). Like the real device it never clears a block, and a sampled token
// depends on everything the sequence reads through its block table, so an engine that gets a table, a position or an input token
// wrong gets other tokens than the flat reference (refTokens). One thing it refuses that the real device allows: to write to a block
// that is in the tables of two open sequences. Such a block has a prompt beginning that both read, or was given away too early.
type fakeDev struct {
	t *testing.T

	// parameters (set before the engine starts)
	blockTokens     int
	poolBlocks      int // kv_blocks_total once the model is loaded
	maxBatch        int
	maxStepTokens   int
	maxOpenSeqs     int
	maxContext      int
	maxBlocksPerSeq int
	eos             uint32
	eosEvery        uint64 // the chain samples EOS with probability 1/eosEvery (0: never)
	vocabFP         uint64
	latency         *pb.LatencyParams
	core            string
	major           uint32
	resetDropsModel bool
	loaded0         bool // the model is loaded before the first call

	// hooks, called outside the lock before a call is carried out (op is "Step", "OpenSeq", ...; n counts the calls of that op)
	before func(ctx context.Context, op string, n int)

	mu          sync.Mutex
	inited      bool
	closed      atomic.Bool
	opCount     map[string]int
	epoch       uint64
	loaded      bool
	faulted     bool
	free        []uint32 // the free stack, top = last
	allocated   map[uint32]bool
	content     map[uint32][]uint64
	seqs        map[uint64]*fseq
	nextSeq     uint64
	slow        float64             // the factor of a SLOW fault; 0: there is none
	produced    map[string]int      // tokens sampled per request tag
	forced      map[string][]uint32 // the first tokens that the sequences of a tag sample, instead of those of the chain
	firstPos    map[string]int      // per tag, the pos_last of its first token; it outlives the sequences
	stepsTotal  int
	resets      int
	calls       []fcall
	faultOn     map[string]int           // op -> nth call that faults the device
	busyOn      map[int]bool             // nth Step that answers BUSY (not carried out)
	loseReplyOn map[int]bool             // nth Step that is carried out but whose reply is lost (UNAVAILABLE)
	failOn      map[string]map[int]error // op -> nth call that answers this error (not carried out)
}

type fseq struct {
	tag      string
	sampling *pb.Sampling
	table    []uint32
}

// fcall records one call, with a copy of what the engine sent.
type fcall struct {
	op      string
	n       int
	step    *pb.StepRequest
	tags    []string // of the entries of a Step
	seqs    []uint64
	blocks  []uint32
	specs   []*pb.SeqSpec
	alloc   uint32
	epochIn uint64
}

func newFake(t *testing.T) *fakeDev {
	return &fakeDev{
		t: t, blockTokens: 16, poolBlocks: 1344, maxBatch: 1024, maxStepTokens: 8192, maxOpenSeqs: 4096, maxContext: 8192,
		maxBlocksPerSeq: 512, eos: 2, vocabFP: 0x819c0d4ed7d64999, core: "simaccel-core/v0", epoch: 1000, nextSeq: 1 << 32,
		latency: &pb.LatencyParams{C0Ns: 8.68e6, C1NsPerToken: 57700, C2NsPerPair: 4.25, C3NsPerSeq: 57700, C4NsPerCtx: 284},
		opCount: map[string]int{}, allocated: map[uint32]bool{}, content: map[uint32][]uint64{}, seqs: map[uint64]*fseq{},
		produced: map[string]int{}, forced: map[string][]uint32{}, firstPos: map[string]int{}, faultOn: map[string]int{},
		busyOn: map[int]bool{}, loseReplyOn: map[int]bool{}, failOn: map[string]map[int]error{},
	}
}

func (d *fakeDev) resetPool() {
	d.free = d.free[:0]
	for b := d.poolBlocks - 1; b >= 0; b-- { // block 0 on top
		d.free = append(d.free, uint32(b))
	}
	d.allocated = map[uint32]bool{}
	d.seqs = map[uint64]*fseq{}
}

func appError(op string, code pb.Code, reason pb.Reason, idx int, msg string) *device.AppError {
	return &device.AppError{Op: op, Code: code, Reason: reason, Index: idx, Msg: msg}
}

var errTransport = status.Error(codes.Unavailable, "fake: the transport failed")

// enter counts the call, runs the hook and handles the generic failures; it returns with d.mu held when ok.
func (d *fakeDev) enter(ctx context.Context, op string) (n int, err error) {
	if d.closed.Load() {
		return 0, status.Error(codes.Canceled, "fake: the client is closed")
	}
	d.mu.Lock()
	if !d.inited {
		d.inited = true
		d.loaded = d.loaded0
		d.resetPool()
	}
	d.opCount[op]++
	n = d.opCount[op]
	d.mu.Unlock()
	if d.before != nil {
		d.before(ctx, op, n)
	}
	if err := ctx.Err(); err != nil {
		return n, status.FromContextError(err).Err()
	}
	d.mu.Lock()
	return n, nil
}

func (d *fakeDev) record(c fcall) {
	d.calls = append(d.calls, c)
}

// injected returns the error that the test planned for this call, if any; the lock is held.
func (d *fakeDev) injected(op string, n int) error {
	if m := d.failOn[op]; m != nil {
		if err, ok := m[n]; ok {
			return err
		}
	}
	return nil
}

// faultNow wipes the device as a DEVICE_ERROR does and leaves it faulted; the lock is held.
func (d *fakeDev) faultNow() {
	d.resetPool()
	d.faulted = true
}

// gate runs the generic checks of a call that the device refuses when faulted; the lock is held.
func (d *fakeDev) gate(op string, n int) error {
	if nth, ok := d.faultOn[op]; ok && nth == n {
		d.faultNow()
		return appError(op, pb.Code_DEVICE_ERROR, pb.Reason_REASON_INJECTED_FAULT, -1, "injected")
	}
	if d.faulted && op != "GetDeviceInfo" && op != "GetStats" && op != "Reset" {
		return appError(op, pb.Code_DEVICE_ERROR, pb.Reason_REASON_FAULTED, -1, "faulted")
	}
	return d.injected(op, n)
}

func (d *fakeDev) Close() error {
	d.closed.Store(true)
	return nil
}

func (d *fakeDev) info() *pb.GetDeviceInfoResponse {
	st := pb.DeviceState_DEVICE_STATE_READY
	if d.faulted {
		st = pb.DeviceState_DEVICE_STATE_FAULTED
	}
	mi := &pb.ModelInfo{Model: 1, ModelId: "sim-7b", Version: "v1", MaxContext: uint32(d.maxContext),
		MaxBlocksPerSeq: uint32(d.maxBlocksPerSeq), LoadTimeNs: 6_750_000_000, TStepMaxNs: 3_000_000_000, KvBytesPerToken: 524288,
		Latency: d.latency}
	r := &pb.GetDeviceInfoResponse{
		Status: &pb.Status{}, InterfaceVersion: &pb.Version{Major: d.major, Minor: 3}, CoreSemantics: d.core, State: st, Epoch: d.epoch,
		BlockTokens: uint32(d.blockTokens), TimeScale: 1, EosToken: d.eos, VocabFingerprint: d.vocabFP, VocabSize: 32768,
		Limits:    &pb.Limits{MaxBatch: uint32(d.maxBatch), MaxStepTokens: uint32(d.maxStepTokens), MaxOpenSeqs: uint32(d.maxOpenSeqs)},
		Available: []*pb.ModelInfo{mi},
	}
	if d.loaded {
		r.KvBlocksTotal = uint32(d.poolBlocks)
		r.Loaded = []*pb.ModelInfo{mi}
	}
	return r
}

func (d *fakeDev) GetDeviceInfo(ctx context.Context) (*pb.GetDeviceInfoResponse, error) {
	n, err := d.enter(ctx, "GetDeviceInfo")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("GetDeviceInfo", n); err != nil {
		return nil, err
	}
	d.record(fcall{op: "GetDeviceInfo", n: n})
	return d.info(), nil
}

func (d *fakeDev) LoadModel(ctx context.Context, modelID, version, path string) (*pb.LoadModelResponse, error) {
	n, err := d.enter(ctx, "LoadModel")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("LoadModel", n); err != nil {
		return nil, err
	}
	d.record(fcall{op: "LoadModel", n: n})
	if modelID != "sim-7b" || version != "v1" {
		return nil, appError("LoadModel", pb.Code_NOT_FOUND, pb.Reason_REASON_MODEL_FILES, -1, "no such model")
	}
	d.loaded = true
	return &pb.LoadModelResponse{Status: &pb.Status{}, KvBlocksTotal: uint32(d.poolBlocks)}, nil
}

func (d *fakeDev) AllocBlocks(ctx context.Context, n uint32) (*pb.AllocBlocksResponse, error) {
	k, err := d.enter(ctx, "AllocBlocks")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("AllocBlocks", k); err != nil {
		return nil, err
	}
	d.record(fcall{op: "AllocBlocks", n: k, alloc: n})
	if n == 0 {
		return nil, appError("AllocBlocks", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BAD_COUNT, -1, "n = 0")
	}
	if int(n) > len(d.free) {
		return &pb.AllocBlocksResponse{Status: &pb.Status{}, BlocksFree: uint32(len(d.free)), Epoch: d.epoch},
			appError("AllocBlocks", pb.Code_OUT_OF_MEMORY, pb.Reason_REASON_NO_FREE_BLOCKS, -1, "")
	}
	out := make([]uint32, n)
	for i := range out {
		b := d.free[len(d.free)-1]
		d.free = d.free[:len(d.free)-1]
		d.allocated[b] = true
		out[i] = b
	}
	return &pb.AllocBlocksResponse{Status: &pb.Status{}, Block: out, BlocksFree: uint32(len(d.free)), Epoch: d.epoch}, nil
}

func (d *fakeDev) FreeBlocks(ctx context.Context, blocks []uint32, expectEpoch uint64) (*pb.FreeBlocksResponse, error) {
	k, err := d.enter(ctx, "FreeBlocks")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("FreeBlocks", k); err != nil {
		return nil, err
	}
	d.record(fcall{op: "FreeBlocks", n: k, blocks: append([]uint32(nil), blocks...), epochIn: expectEpoch})
	if expectEpoch != 0 && expectEpoch != d.epoch {
		return nil, appError("FreeBlocks", pb.Code_STALE_EPOCH, pb.Reason_REASON_EPOCH, -1, "")
	}
	if len(blocks) == 0 {
		return nil, appError("FreeBlocks", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BAD_COUNT, -1, "")
	}
	seen := map[uint32]bool{}
	for i, b := range blocks {
		switch {
		case int(b) >= d.poolBlocks:
			return nil, appError("FreeBlocks", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BLOCK_OUT_OF_RANGE, i, "")
		case !d.allocated[b] || seen[b]:
			return nil, appError("FreeBlocks", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BLOCK_NOT_ALLOCATED, i, "")
		}
		seen[b] = true
	}
	for _, b := range blocks {
		delete(d.allocated, b)
		d.free = append(d.free, b)
	}
	return &pb.FreeBlocksResponse{Status: &pb.Status{}, BlocksFree: uint32(len(d.free))}, nil
}

func validTag(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for _, c := range []byte(s) {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == ':', c == '/', c == '@', c == '=', c == '+', c == '-':
		default:
			return false
		}
	}
	return true
}

func (d *fakeDev) OpenSeq(ctx context.Context, specs []*pb.SeqSpec) (*pb.OpenSeqResponse, error) {
	k, err := d.enter(ctx, "OpenSeq")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("OpenSeq", k); err != nil {
		return nil, err
	}
	cl := make([]*pb.SeqSpec, len(specs))
	for i, s := range specs {
		cl[i] = proto.Clone(s).(*pb.SeqSpec)
	}
	d.record(fcall{op: "OpenSeq", n: k, specs: cl})
	if len(specs) == 0 {
		return nil, appError("OpenSeq", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BAD_COUNT, -1, "")
	}
	for i, s := range specs {
		switch {
		case !validTag(s.RequestTag):
			return nil, appError("OpenSeq", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BAD_TAG, i, s.RequestTag)
		case s.Sampling == nil || s.Sampling.Temperature < 0 || s.Sampling.Temperature > 2 || s.Sampling.TopP < 0 || s.Sampling.TopP > 1:
			return nil, appError("OpenSeq", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BAD_SAMPLING, i, "")
		case s.Model != 1 || !d.loaded:
			return nil, appError("OpenSeq", pb.Code_NOT_FOUND, pb.Reason_REASON_UNKNOWN_MODEL, i, "")
		case s.Lora != 0:
			return nil, appError("OpenSeq", pb.Code_UNSUPPORTED, pb.Reason_REASON_FEATURE, i, "")
		}
	}
	if len(d.seqs)+len(specs) > d.maxOpenSeqs {
		return nil, appError("OpenSeq", pb.Code_LIMIT_EXCEEDED, pb.Reason_REASON_TOO_MANY_SEQS, -1, "")
	}
	out := make([]uint64, len(specs))
	for i, s := range specs {
		d.nextSeq++
		out[i] = d.nextSeq
		d.seqs[d.nextSeq] = &fseq{tag: s.RequestTag, sampling: proto.Clone(s.Sampling).(*pb.Sampling)}
	}
	return &pb.OpenSeqResponse{Status: &pb.Status{}, Seq: out, Epoch: d.epoch}, nil
}

func (d *fakeDev) CloseSeq(ctx context.Context, seqs []uint64) (*pb.CloseSeqResponse, error) {
	k, err := d.enter(ctx, "CloseSeq")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("CloseSeq", k); err != nil {
		return nil, err
	}
	d.record(fcall{op: "CloseSeq", n: k, seqs: append([]uint64(nil), seqs...)})
	if len(seqs) == 0 {
		return nil, appError("CloseSeq", pb.Code_INVALID_ARGUMENT, pb.Reason_REASON_BAD_COUNT, -1, "")
	}
	var closed, unknown uint32
	for _, s := range seqs {
		if _, ok := d.seqs[s]; ok {
			delete(d.seqs, s)
			closed++
		} else {
			unknown++
		}
	}
	return &pb.CloseSeqResponse{Status: &pb.Status{}, Closed: closed, Unknown: unknown}, nil
}

func (d *fakeDev) GetStats(ctx context.Context) (*pb.DeviceStats, error) {
	n, err := d.enter(ctx, "GetStats")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("GetStats", n); err != nil {
		return nil, err
	}
	d.record(fcall{op: "GetStats", n: n})
	st := pb.DeviceState_DEVICE_STATE_READY
	if d.faulted {
		st = pb.DeviceState_DEVICE_STATE_FAULTED
	}
	total := uint32(0)
	if d.loaded {
		total = uint32(d.poolBlocks)
	}
	return &pb.DeviceStats{State: st, Epoch: d.epoch, KvBlocksTotal: total, KvBlocksAllocated: uint32(len(d.allocated)),
		SeqsOpen: uint32(len(d.seqs)), StepsTotal: uint64(d.stepsTotal), ResetsTotal: uint64(d.resets)}, nil
}

func (d *fakeDev) Reset(ctx context.Context) (*pb.ResetResponse, error) {
	n, err := d.enter(ctx, "Reset")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("Reset", n); err != nil {
		return nil, err
	}
	d.record(fcall{op: "Reset", n: n})
	d.epoch++
	d.resets++
	d.faulted = false
	d.resetPool()
	if d.resetDropsModel {
		d.loaded = false
	}
	r := &pb.ResetResponse{Status: &pb.Status{}, Epoch: d.epoch}
	if d.loaded {
		r.KvBlocksTotal = uint32(d.poolBlocks)
	}
	return r, nil
}

// ---- Step: the chain function ----

func mix(a, b uint64) uint64 {
	x := a ^ (b + 0x9e3779b97f4a7c15 + (a << 6) + (a >> 2))
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// chainSlot is the content of the slot at position p: it depends on the token, the position, the previous slot and all slots before.
func chainSlot(prev, agg uint64, tok uint32, p int) uint64 {
	return mix(mix(prev, uint64(tok)), mix(agg, uint64(p)))
}

// chainToken is the token sampled after the slot at the last position written: a function of that slot, of everything before it and
// of the seed (the temperature does not matter here). Lower-case ASCII letters, or EOS with probability 1/eosEvery.
func chainToken(last, agg, seed uint64, eosEvery uint64, eos uint32) uint32 {
	h := mix(mix(last, agg), seed)
	if eosEvery > 0 && (h>>17)%eosEvery == 0 {
		return eos
	}
	return 16 + 'a' + uint32(h%26)
}

func (d *fakeDev) slotAt(table []uint32, p int) uint64 {
	b := table[p/d.blockTokens]
	c := d.content[b]
	if c == nil {
		return 0
	}
	return c[p%d.blockTokens]
}

func (d *fakeDev) setSlot(table []uint32, p int, v uint64) {
	b := table[p/d.blockTokens]
	c := d.content[b]
	if c == nil {
		c = make([]uint64, d.blockTokens)
		d.content[b] = c
	}
	c[p%d.blockTokens] = v
}

func (d *fakeDev) Step(ctx context.Context, req *pb.StepRequest) (*pb.StepResponse, error) {
	k, err := d.enter(ctx, "Step")
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := d.gate("Step", k); err != nil {
		return nil, err
	}
	c := fcall{op: "Step", n: k, step: proto.Clone(req).(*pb.StepRequest)}
	for _, h := range req.Seq {
		if s := d.seqs[h]; s != nil {
			c.tags = append(c.tags, s.tag)
		}
	}
	d.record(c)
	if d.busyOn[k] {
		return nil, appError("Step", pb.Code_BUSY, pb.Reason_REASON_STEP_IN_FLIGHT, -1, "")
	}
	resp, serr := d.runStep(req)
	if serr != nil {
		return nil, serr
	}
	if d.loseReplyOn[k] {
		return nil, errTransport
	}
	return resp, nil
}

func (d *fakeDev) runStep(r *pb.StepRequest) (*pb.StepResponse, error) {
	n := len(r.Seq)
	bad := func(reason pb.Reason, i int) error {
		return appError("Step", pb.Code_INVALID_ARGUMENT, reason, i, "")
	}
	if n == 0 {
		return nil, bad(pb.Reason_REASON_BAD_COUNT, -1)
	}
	if len(r.Flags) != n || len(r.Pos) != n || len(r.NIn) != n || len(r.Keep) != n || len(r.NAppend) != n {
		return nil, bad(pb.Reason_REASON_COLUMN_LENGTH, 0)
	}
	if n > d.maxBatch {
		return nil, appError("Step", pb.Code_LIMIT_EXCEEDED, pb.Reason_REASON_BATCH_TOO_LARGE, -1, "")
	}
	sumIn, sumApp := 0, 0
	for i := 0; i < n; i++ {
		sumIn += int(r.NIn[i])
		sumApp += int(r.NAppend[i])
	}
	if len(r.InTokens) != sumIn || len(r.AppendBlocks) != sumApp {
		return nil, bad(pb.Reason_REASON_COLUMN_LENGTH, 0)
	}
	if sumIn > d.maxStepTokens {
		return nil, appError("Step", pb.Code_LIMIT_EXCEEDED, pb.Reason_REASON_STEP_TOKENS, -1, "")
	}
	seen := map[uint64]bool{}
	offIn, offApp := 0, 0
	type work struct {
		s     *fseq
		in    []uint32
		table []uint32 // of the sequence, once the Step has changed it
		pos   int
		flag  uint32
	}
	ws := make([]work, n)
	for i := 0; i < n; i++ {
		s := d.seqs[r.Seq[i]]
		if s == nil {
			return nil, appError("Step", pb.Code_NOT_FOUND, pb.Reason_REASON_UNKNOWN_SEQ, i, "")
		}
		if seen[r.Seq[i]] {
			return nil, bad(pb.Reason_REASON_DUPLICATE_SEQ, i)
		}
		seen[r.Seq[i]] = true
		fl := r.Flags[i]
		if fl&^3 != 0 {
			return nil, bad(pb.Reason_REASON_BAD_FLAGS, i)
		}
		nin := int(r.NIn[i])
		if (fl&1 == 0 && nin != 1) || nin < 1 {
			return nil, bad(pb.Reason_REASON_BAD_COUNT, i)
		}
		if fl&1 == 0 && fl&2 != 0 { // NO_SAMPLE on a decode: allowed by the card, the tests never do it
			return nil, bad(pb.Reason_REASON_BAD_FLAGS, i)
		}
		pos := int(r.Pos[i])
		if pos+nin > d.maxContext {
			return nil, bad(pb.Reason_REASON_BAD_POSITION, i)
		}
		keep := int(r.Keep[i])
		if keep > len(s.table) {
			return nil, bad(pb.Reason_REASON_KEEP_TOO_LARGE, i)
		}
		if keep+int(r.NAppend[i]) > d.maxBlocksPerSeq {
			return nil, appError("Step", pb.Code_LIMIT_EXCEEDED, pb.Reason_REASON_TABLE_TOO_LONG, i, "")
		}
		in := r.InTokens[offIn : offIn+nin]
		for _, t := range in {
			if t >= 32768 {
				return nil, bad(pb.Reason_REASON_BAD_TOKEN, i)
			}
		}
		app := r.AppendBlocks[offApp : offApp+int(r.NAppend[i])]
		for j, b := range app {
			if int(b) >= d.poolBlocks {
				return nil, bad(pb.Reason_REASON_BLOCK_OUT_OF_RANGE, offApp+j)
			}
			if !d.allocated[b] {
				return nil, bad(pb.Reason_REASON_BLOCK_NOT_ALLOCATED, offApp+j)
			}
		}
		if (keep+len(app))*d.blockTokens < pos+nin {
			return nil, bad(pb.Reason_REASON_TABLE_TOO_SHORT, i)
		}
		offIn += nin
		offApp += len(app)
		ws[i] = work{s: s, in: in, table: append(append([]uint32(nil), s.table[:keep]...), app...), pos: pos, flag: fl}
	}
	readers := map[uint32]int{} // how many sequences have the block in their table
	for h, s := range d.seqs {
		if !seen[h] {
			for _, b := range s.table {
				readers[b]++
			}
		}
	}
	for _, w := range ws {
		for _, b := range w.table {
			readers[b]++
		}
	}
	for i, w := range ws {
		for k := w.pos / d.blockTokens; k <= (w.pos+len(w.in)-1)/d.blockTokens; k++ {
			if readers[w.table[k]] > 1 {
				return nil, bad(pb.Reason_REASON_DUPLICATE_BLOCK, i)
			}
		}
	}
	// carry out: tables first, then the entries in index order
	resp := &pb.StepResponse{Status: &pb.Status{}, Token: make([]uint32, n), StepId: uint64(d.stepsTotal + 1), Epoch: d.epoch,
		TStepNs: uint64(d.stepTime(r) * max(d.slow, 1))}
	for i := range ws {
		w := &ws[i]
		w.s.table = w.table
		var prev, agg uint64
		for p := 0; p < w.pos; p++ { // everything before the first input position, read through the table
			v := d.slotAt(w.s.table, p)
			prev = v
			agg ^= v
		}
		for j, t := range w.in {
			p := w.pos + j
			v := chainSlot(prev, agg, t, p)
			d.setSlot(w.s.table, p, v)
			prev = v
			agg ^= v
		}
		if w.flag&2 == 0 {
			var seed uint64
			if w.s.sampling.Temperature > 0 {
				seed = w.s.sampling.Seed
			}
			tok := chainToken(prev, agg, seed, d.eosEvery, d.eos)
			if f := d.forced[w.s.tag]; f != nil {
				posLast := w.pos + len(w.in) - 1
				if _, known := d.firstPos[w.s.tag]; !known {
					d.firstPos[w.s.tag] = posLast
				}
				if i := posLast - d.firstPos[w.s.tag]; i < len(f) {
					tok = f[i]
				}
			}
			resp.Token[i] = tok
			d.produced[w.s.tag]++
		}
	}
	d.stepsTotal++
	return resp, nil
}

// stepTime is the time that the latency model gives for a Step (simaccel.md Section 4), in ns.
func (d *fakeDev) stepTime(r *pb.StepRequest) float64 {
	var prefillTokens, prefillPairs, prefillPrefix, decodeSeqs, decodeCtx float64
	for i := range r.Seq {
		n, pos := float64(r.NIn[i]), float64(r.Pos[i])
		if r.Flags[i]&1 != 0 {
			prefillTokens += n
			prefillPairs += n*pos + n*(n+1)/2
			prefillPrefix += pos
		} else {
			decodeSeqs++
			decodeCtx += pos + 1
		}
	}
	return 8.68e6 + 57700*(prefillTokens+decodeSeqs) + 4.25*prefillPairs + 284*(decodeCtx+prefillPrefix)
}

// refTokens is the flat reference: the tokens that a sequence with this prompt and seed samples, whatever the engine does with
// blocks. It stops after maxTokens tokens or after EOS.
func refTokens(prompt []uint32, seed uint64, temperature float32, maxTokens int, eosEvery uint64, eos uint32, forced []uint32) []uint32 {
	slots := make([]uint64, 0, len(prompt)+maxTokens)
	var prev, agg uint64
	feed := func(t uint32) {
		v := chainSlot(prev, agg, t, len(slots))
		slots = append(slots, v)
		prev = v
		agg ^= v
	}
	for _, t := range prompt {
		feed(t)
	}
	if temperature <= 0 {
		seed = 0
	}
	var out []uint32
	for len(out) < maxTokens {
		tok := chainToken(prev, agg, seed, eosEvery, eos)
		if len(out) < len(forced) {
			tok = forced[len(out)]
		}
		out = append(out, tok)
		if tok == eos {
			break
		}
		feed(tok)
	}
	return out
}

// ---- inspection helpers (tests call them while the engine may still run) ----

func (d *fakeDev) snapshot() (allocated, seqs, resets int, epoch uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.allocated), len(d.seqs), d.resets, d.epoch
}

func (d *fakeDev) callList() []fcall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]fcall(nil), d.calls...)
}

func (d *fakeDev) countOf(op string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.opCount[op]
}

func (d *fakeDev) producedFor(tag string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.produced[tag]
}

// stepCalls returns the Step calls in order.
func (d *fakeDev) stepCalls() []fcall {
	var out []fcall
	for _, c := range d.callList() {
		if c.op == "Step" {
			out = append(out, c)
		}
	}
	return out
}

// steps returns the Step requests in order.
func (d *fakeDev) steps() []*pb.StepRequest {
	var out []*pb.StepRequest
	for _, c := range d.stepCalls() {
		out = append(out, c.step)
	}
	return out
}

// ---- an observer that records ----

type obsRec struct {
	tokens    atomic.Int64
	qdepth    atomic.Int64
	kv        atomic.Int64
	qmax      atomic.Int64
	preempted atomic.Int64
	hits      atomic.Int64
}

func (o *obsRec) TokensGenerated(n int) { o.tokens.Add(int64(n)) }
func (o *obsRec) SetQueueDepth(n int) {
	o.qdepth.Store(int64(n))
	for {
		m := o.qmax.Load()
		if int64(n) <= m || o.qmax.CompareAndSwap(m, int64(n)) {
			return
		}
	}
}
func (o *obsRec) SetKVBlocksUsed(n int) { o.kv.Store(int64(n)) }
func (o *obsRec) Preempted()            { o.preempted.Add(1) }
func (o *obsRec) PrefixHit(tokens int)  { o.hits.Add(int64(tokens)) }

var _ shared.EngineObserver = (*obsRec)(nil)

func (c fcall) String() string { return fmt.Sprintf("%s#%d", c.op, c.n) }

// seqOf returns the handle of the open sequence with this tag (0 if there is none).
func (d *fakeDev) seqOf(tag string) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	for h, s := range d.seqs {
		if s.tag == tag {
			return h
		}
	}
	return 0
}

// FaultNow faults the device at once (as an injected DEVICE_ERROR does while the device is idle).
func (d *fakeDev) FaultNow() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.faultNow()
}

func (d *fakeDev) setSlow(factor float64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.slow = factor
}

func (d *fakeDev) setForced(tag string, toks ...uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.forced[tag] = toks
}

// openings lists the tags of every OpenSeq call that a healthy device got, in order.
func (d *fakeDev) openings() [][]string {
	var out [][]string
	for _, c := range d.callList() {
		if c.op == "OpenSeq" {
			var tags []string
			for _, s := range c.specs {
				tags = append(tags, s.RequestTag)
			}
			out = append(out, tags)
		}
	}
	return out
}

// entry is a Step entry, with the block table that its sequence has during the Step.
type entry struct {
	step  int // the number of the Step, from 1
	tag   string
	flags uint32
	pos   int
	n     int // input tokens
	table []uint32
}

// entries lists the entries of all Steps in order, except for those of a Step that met a fault. It is for tests in which the device
// refuses no Step.
func (d *fakeDev) entries() []entry {
	var out []entry
	tables := map[uint64][]uint32{}
	for k, c := range d.stepCalls() {
		app := c.step.AppendBlocks
		for i, h := range c.step.Seq {
			tables[h] = append(append([]uint32(nil), tables[h][:c.step.Keep[i]]...), app[:c.step.NAppend[i]]...)
			app = app[c.step.NAppend[i]:]
			out = append(out, entry{k + 1, c.tags[i], c.step.Flags[i], int(c.step.Pos[i]), int(c.step.NIn[i]), tables[h]})
		}
	}
	return out
}

// prefilled adds up the input tokens of the PREFILL entries of all Steps.
func (d *fakeDev) prefilled() int {
	n := 0
	for _, en := range d.entries() {
		if en.flags&flagPrefill != 0 {
			n += en.n
		}
	}
	return n
}

// stepsWithSeq counts the Step requests that include the sequence.
func (d *fakeDev) stepsWithSeq(seq uint64) int {
	n := 0
	for _, r := range d.steps() {
		for _, s := range r.Seq {
			if s == seq {
				n++
			}
		}
	}
	return n
}

// injectFault makes the nth call of op (counting from the start) fault the device; safe while the engine runs.
func (d *fakeDev) injectFault(op string, nth int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.faultOn[op] = nth
}

func (d *fakeDev) resetCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.resets
}
