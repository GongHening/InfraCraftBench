package main

import (
	"math"
	"os"
	"testing"
)

func TestBadCountBoundary(t *testing.T) {
	// Independent values from the native Python grader. 458 observations
	// cannot demonstrate 99% success at 99% confidence even with no errors.
	for n, want := range map[int64]int64{0: -1, 1: -1, 458: -1, 459: 0, 660: 0, 1000: 2, 2500: 13, 10000: 77, 1000000: 9768, 5000000: 49482} {
		if got := maxBad99(n); got != want {
			t.Fatalf("n=%d: got %d, want %d", n, got, want)
		}
	}
}

func TestExactBounds(t *testing.T) {
	for _, tt := range []struct{ n, timeout, refused, want, wantOK, wantUnique int64 }{
		{458, 0, 0, -1, -1, -1}, {459, 0, 0, 2000001, 2000001, 2000001},
		{1000, 3, 0, -1, -1, -1}, {1000, 0, 3, 3000001, -1, -1},
		{1000, 1, 1, 2000001, 3000001, 2000001}, {1000, 1, 2, 3000001, -1, -1},
		{1000, 2, 0, 2000001, 2000001, 2000001},
	} {
		c := confidenceStats{}
		for i := tt.timeout; i < tt.n; i++ {
			ok := i >= tt.timeout+tt.refused
			ns := int64(2000001)
			if !ok {
				ns = 3000001
			}
			c.samples.add(ns, ok)
		}
		if err := c.finish(tt.n, tt.timeout, tt.n-tt.timeout-tt.refused); err != nil {
			t.Fatal(err)
		}
		for i, pair := range []struct {
			got  *int64
			want int64
		}{{c.Bound, tt.want}, {c.BoundOK, tt.wantOK}, {c.BoundUnique, tt.wantUnique}} {
			if pair.want < 0 && pair.got != nil || pair.want >= 0 && (pair.got == nil || *pair.got != pair.want) {
				t.Fatalf("case %+v, bound %d: got %v, want %d", tt, i, pair.got, pair.want)
			}
		}
	}
}

func TestSpilledSamples(t *testing.T) {
	dir := t.TempDir()
	c := confidenceStats{}
	c.samples.dir = dir
	const n = 2*(blockBytes/8) + 71
	// Every fifth operation is a tie, with late rejections straddling block boundaries.
	var refused int64
	for i := 0; i < n; i++ {
		ok := (i+1)%(blockBytes/8) != 0 && i != n-1
		if !ok {
			refused++
		}
		c.samples.add(int64(i/5)<<32|12345, ok)
	}
	if c.samples.spill == nil || cap(c.samples.buf) != blockBytes {
		t.Fatal("samples did not spill")
	}
	if err := c.finish(n+2, 2, n-refused); err != nil {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatal("leaked sample file")
	}
	for j, bound := range []*int64{c.Bound, c.BoundOK, c.BoundUnique} {
		if bound == nil {
			t.Fatal("unexpected null bound")
		}
		for _, delta := range []int64{-1, 0} {
			var bad int64 = 2
			for i := 0; i < n; i++ {
				fail := (i+1)%(blockBytes/8) == 0 || i == n-1
				slow := (int64(i/5)<<32 | 12345) > *bound+delta
				if j > 0 && fail {
					bad++
				}
				if slow && (j != 2 || !fail) {
					bad++
				}
			}
			if (bad <= c.MaxBad) != (delta == 0) {
				t.Fatalf("bound %d at delta %d: bad %d/%d", j, delta, bad, c.MaxBad)
			}
		}
	}
}

func TestInvalidSampleAccounting(t *testing.T) {
	c := confidenceStats{}
	c.samples.add(10, true)
	if err := c.finish(2, 0, 2); err == nil {
		t.Fatal("undetected missing sample")
	}
	c.samples.add(-1, false)
	if err := c.finish(1, 0, 1); err == nil {
		t.Fatal("undetected negative latency")
	}
	c = confidenceStats{}
	for i := 0; i < 459; i++ {
		c.samples.add(math.MaxInt64, true)
	}
	if err := c.finish(459, 0, 459); err != nil || c.Bound == nil || *c.Bound != math.MaxInt64 {
		t.Fatal("latency truncated")
	}
}
