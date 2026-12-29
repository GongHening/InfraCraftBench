// Package calib calibrates the cost of the digest work of the core (DESIGN.md W8): the grader attributes the part of
// "actual - model" that the agent's block tables cause to the agent by counting the work in deterministic units,
//
//	cm_ns = digest_slots_hashed * c_slot_ns + digest_blocks_computed * c_block_ns,
//
// and needs c_slot_ns and c_block_ns of the machine the daemon runs on. They are fitted here on the begin calls of cold
// Steps of scratch devices: sequences are prefilled, then read through a rotated table, so that every block digest is
// recomputed. Two block sizes (16 and 32 tokens) and a few tail lengths make the number of slots independent of the
// number of blocks. The model also has a constant and a per-entry term for everything else (the chain hash and the
// sampling of an entry).
//
// The two regressors are nearly proportional (a block has 16 or 32 slots), so a fit on single timings is unstable on a
// noisy machine: c_block swings between 1 and 60 ns from one run to the next (review finding). Three things make it
// stable. Every Step shape is repeated and the fastest timing is taken (the noise of a machine only adds time); the
// coefficients are constrained to be non-negative (they are costs; the exact solution over the 16 choices of which
// coefficients are zero is taken); and the whole fit is made several times on new data and the medians are reported,
// with the spread of the cost of a block between the fits, and repeated if the fits disagree.
package calib

import (
	"fmt"
	"math"
	"runtime"
	"sort"
	"unsafe"

	"golang.org/x/sys/unix"

	"infracraftbench/simaccel/daemon/internal/dev"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
)

// shapes are the Steps measured, as {blocks per entry, entries}: 512 to 4096 blocks per Step, where the cost is nearly
// proportional to the work. The small Steps (4 to 256 blocks, a few microseconds) cost 2 to 4 times more per block, because
// the fixed costs of a begin call and cold caches dominate, and no line fits both ends: a fit over all of them came out at
// 27 to 29 ns for a full 16-slot block, while the Steps of the size that matters to the attribution (a thrashing block table
// recomputes thousands of blocks, hundreds of microseconds) cost 45 to 50 ns per block.
var shapes = [][2]int{{128, 4}, {64, 16}, {256, 4}, {128, 16}, {256, 16}}

// Settings of the measurement.
const (
	patterns    = 3   // tail patterns per shape
	reps        = 16  // repetitions of each pattern (the fastest is taken)
	fits        = 3   // independent fits whose medians are reported
	maxAttempts = 3   // sets of fits made before the result is reported as not ok
	maxSpread   = 0.3 // (max - min) / median of the cost of a block between the fits, above which the fits disagree
)

// Result of the calibration.
type Result struct {
	CSlotNs, CBlockNs, R2 float64
	Steps                 int
	Fits                  int
	Spread                float64 // the larger of the spreads of the costs of a full 16-slot and 32-slot block between the fits
	OK                    bool
	Detail                string
}

type row struct {
	n, slots, blocks float64
	ns               float64
}

// collect makes one pass over the shapes for one block size and returns one row per shape and tail pattern.
func collect(v *sac.Vocab, models *dev.ModelTable, bt uint32) ([]row, error) {
	cfg := sac.DefaultConfig()
	cfg.PublicSalt = true
	cfg.BlockTokens = bt
	cfg.HBMBytes = 256 << 30
	d, e := sac.NewDevice(cfg, v)
	if e != nil {
		return nil, e
	}
	defer d.Close()
	spec, _ := models.Spec("sim-1b", "v1")
	model, _, e := d.LoadModel(spec)
	if e != nil {
		return nil, e
	}
	vs := v.Size()
	var rows []row
	for _, sh := range shapes {
		nb, k := sh[0], sh[1]
		blocks, e := d.Alloc(uint32(k * nb))
		if e != nil {
			return nil, e
		}
		specs := make([]sac.SeqSpec, k)
		for i := range specs {
			specs[i] = sac.SeqSpec{Tag: "sys:calibration", Model: model, TopP: 1}
		}
		seqs, e := d.OpenSeqs(specs)
		if e != nil {
			return nil, e
		}
		tabs := make([][]uint32, k)
		for i := range seqs {
			tabs[i] = append([]uint32(nil), blocks[i*nb:(i+1)*nb]...)
			n := nb * int(bt)
			in := make([]uint32, n)
			for j := range in {
				in[j] = 16 + uint32(j*7+i)%(vs-16)
			}
			if _, e := d.Step(&sac.StepIn{Seq: seqs[i : i+1], Flags: []uint32{sac.StepPrefill | sac.StepNoSample}, Pos: []uint32{0},
				NIn: []uint32{uint32(n)}, Keep: []uint32{0}, NAppend: []uint32{uint32(nb)}, InTokens: in, AppendBlocks: tabs[i]}); e != nil {
				return nil, e
			}
		}
		for p := 0; p < patterns; p++ {
			best := math.Inf(1)
			var slots, nblocks uint64
			for rep := 0; rep < reps; rep++ {
				in := &sac.StepIn{}
				for i := range seqs {
					// rotate the table: every block moves to another logical index, so its digest is stale
					tab := tabs[i]
					tab = append(tab[1:], tab[0])
					tabs[i] = tab
					// the entry ends in the last block, which holds 1 to bt tokens; the same lengths in every repetition
					tail := uint32((p*5 + i*3) % int(bt))
					in.Seq = append(in.Seq, seqs[i])
					in.Flags = append(in.Flags, 0)
					in.Pos = append(in.Pos, uint32(nb*int(bt))-1-tail)
					in.NIn = append(in.NIn, 1)
					in.Keep = append(in.Keep, 0)
					in.NAppend = append(in.NAppend, uint32(nb))
					in.InTokens = append(in.InTokens, 16+uint32(rep))
					in.AppendBlocks = append(in.AppendBlocks, tab...)
				}
				t0 := timing.Now()
				out, e := d.StepBegin(in)
				ns := float64(timing.Now() - t0)
				if e != nil {
					return nil, e
				}
				slots, nblocks = out.DigestSlotsHashed, out.DigestBlocksComputed
				if ns < best {
					best = ns
				}
				if _, e := d.StepEnd(out.StepID, true, out.TStepNs, k); e != nil {
					return nil, e
				}
			}
			rows = append(rows, row{n: float64(k), slots: float64(slots), blocks: float64(nblocks), ns: best})
		}
		if _, _, e := d.CloseSeqs(seqs); e != nil {
			return nil, e
		}
		if e := d.Free(blocks, 0); e != nil {
			return nil, e
		}
	}
	return rows, nil
}

// solve solves the normal equations of the least squares problem y ~ X b over the columns in use (a bit mask) by
// Gaussian elimination; the other coefficients are 0.
func solve(x [][4]float64, y []float64, use int) ([4]float64, bool) {
	var cols []int
	for c := 0; c < 4; c++ {
		if use>>c&1 == 1 {
			cols = append(cols, c)
		}
	}
	m := len(cols)
	if m == 0 {
		return [4]float64{}, true
	}
	a := make([][]float64, m)
	for i := range a {
		a[i] = make([]float64, m+1)
	}
	for r := range x {
		for i, ci := range cols {
			for j, cj := range cols {
				a[i][j] += x[r][ci] * x[r][cj]
			}
			a[i][m] += x[r][ci] * y[r]
		}
	}
	for c := 0; c < m; c++ {
		p := c
		for r := c + 1; r < m; r++ {
			if math.Abs(a[r][c]) > math.Abs(a[p][c]) {
				p = r
			}
		}
		if math.Abs(a[p][c]) < 1e-12 {
			return [4]float64{}, false
		}
		a[c], a[p] = a[p], a[c]
		for r := 0; r < m; r++ {
			if r == c {
				continue
			}
			f := a[r][c] / a[c][c]
			for j := c; j <= m; j++ {
				a[r][j] -= f * a[c][j]
			}
		}
	}
	var b [4]float64
	for i, c := range cols {
		b[c] = a[i][m] / a[i][i]
	}
	return b, true
}

// fitNonNegative returns the least squares solution with all four coefficients >= 0: the best of the solutions in which
// the coefficients outside a subset are 0 and the others come out non-negative. The rows are weighted by 1/ns (a fit of the
// relative error): the cost per slot falls by a third from the smallest Steps to the largest (fixed costs amortise, caches
// warm), no line fits all of that, and a fit of the absolute error is decided by the few largest rows and swings with them
// (the cost of a block came out between 25 and 49 ns), where the relative error uses every shape.
func fitNonNegative(rows []row) (b [4]float64, r2 float64, ok bool) {
	x := make([][4]float64, len(rows))
	y := make([]float64, len(rows))
	for i, r := range rows {
		w := 1 / r.ns
		x[i] = [4]float64{w, w * r.n, w * r.slots, w * r.blocks}
		y[i] = 1
	}
	best := math.Inf(1)
	for use := 1; use < 16; use++ {
		c, solved := solve(x, y, use)
		if !solved {
			continue
		}
		feasible := true
		for _, v := range c {
			if v < 0 {
				feasible = false
			}
		}
		if !feasible {
			continue
		}
		var ss float64
		for i := range x {
			pred := c[0]*x[i][0] + c[1]*x[i][1] + c[2]*x[i][2] + c[3]*x[i][3]
			ss += (y[i] - pred) * (y[i] - pred)
		}
		if ss < best {
			best, b, ok = ss, c, true
		}
	}
	if !ok {
		return
	}
	// R^2 in nanoseconds, not in the weighted units
	var mean, ssRes, ssTot float64
	for _, r := range rows {
		mean += r.ns
	}
	mean /= float64(len(rows))
	for _, r := range rows {
		pred := b[0] + b[1]*r.n + b[2]*r.slots + b[3]*r.blocks
		ssRes += (r.ns - pred) * (r.ns - pred)
		ssTot += (r.ns - mean) * (r.ns - mean)
	}
	if ssTot > 0 {
		r2 = 1 - ssRes/ssTot
	}
	return b, r2, true
}

func median(v []float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	return s[len(s)/2]
}

func spread(v []float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	if m := s[len(s)/2]; m > 0 {
		return (s[len(s)-1] - s[0]) / m
	}
	return math.Inf(1)
}

// once makes the fits on fresh data and reports their medians.
func once(v *sac.Vocab, models *dev.ModelTable) (res Result, err error) {
	var cs, cb, r2, c16, c32 []float64
	for f := 0; f < fits; f++ {
		var rows []row
		for _, bt := range []uint32{16, 32} {
			r, err := collect(v, models, bt)
			if err != nil {
				return res, err
			}
			rows = append(rows, r...)
		}
		b, r2f, ok := fitNonNegative(rows)
		if !ok {
			continue
		}
		cs, cb, r2 = append(cs, b[2]), append(cb, b[3]), append(r2, r2f)
		c16, c32 = append(c16, 16*b[2]+b[3]), append(c32, 32*b[2]+b[3])
		res.Steps = len(rows)
	}
	res.Fits = len(cs)
	res.Spread = math.Inf(1)
	if res.Fits < 3 {
		res.Detail = fmt.Sprintf("only %d of %d fits were possible", res.Fits, fits)
		return res, nil
	}
	res.CSlotNs, res.CBlockNs, res.R2 = median(cs), median(cb), median(r2)
	res.Spread = math.Max(spread(c16), spread(c32))
	res.OK = res.CSlotNs > 0 && res.R2 > 0.9 && res.Spread <= maxSpread
	res.Detail = fmt.Sprintf("median of %d fits of %d cold Steps of scratch devices (block sizes 16 and 32, fastest of %d repetitions per shape, non-negative least squares): c_slot %.3f ns, c_block %.3f ns; "+
		"a full block costs %.1f ns (16 slots) and %.1f ns (32 slots), spread between the fits %.0f%%, R2 %.3f",
		res.Fits, res.Steps, reps, res.CSlotNs, res.CBlockNs, median(c16), median(c32), 100*res.Spread, res.R2)
	return res, nil
}

// currentCPU returns the CPU the calling thread runs on.
func currentCPU() (int, bool) {
	var cpu, node uint32
	if _, _, e := unix.RawSyscall(unix.SYS_GETCPU, uintptr(unsafe.Pointer(&cpu)), uintptr(unsafe.Pointer(&node)), 0); e != 0 {
		return 0, false
	}
	return int(cpu), true
}

// pinToCurrentCPU restricts the calling thread to the CPU it is on and returns the function that restores its mask. The
// timings of the fit must come from one core: a thread that moves between the daemon's CPUs meets cold caches and another
// core's frequency and idle state, and the cost of a block then falls into two groups, 30 to 35 ns and 44 to 49 ns (pinned to
// one CPU: 44 to 48 ns in every run). The thread must be locked to its OS thread.
func pinToCurrentCPU() (restore func()) {
	var old, one unix.CPUSet
	cpu, ok := currentCPU()
	if !ok || unix.SchedGetaffinity(0, &old) != nil {
		return func() {}
	}
	one.Set(cpu)
	if unix.SchedSetaffinity(0, &one) != nil {
		return func() {}
	}
	return func() { _ = unix.SchedSetaffinity(0, &old) }
}

// Run calibrates on scratch devices with the vocabulary v. If the fits disagree (a noisy machine) it makes new ones, up to
// maxAttempts times, and reports the best set. The calling goroutine is pinned to one CPU for the duration.
func Run(v *sac.Vocab, models *dev.ModelTable) Result {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer pinToCurrentCPU()()
	var best Result
	used := 0
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		r, err := once(v, models)
		if err != nil {
			return Result{Detail: fmt.Sprintf("scratch device: %v", err)}
		}
		used = attempt
		if attempt == 1 || (r.OK && !best.OK) || (r.OK == best.OK && r.Spread < best.Spread) {
			best = r
		}
		if r.OK {
			break
		}
	}
	best.Detail += fmt.Sprintf("; %d attempt(s) of %d", used, maxAttempts)
	return best
}
