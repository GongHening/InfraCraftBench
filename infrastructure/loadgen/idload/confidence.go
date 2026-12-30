package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
)

// Same one-sided binomial test as the native Python grader. The CDF increases
// with bad, so the last accepted count takes a single scan, even at high QPS.
func maxBad99(n int64) int64 {
	q := 0.99
	p := 1 - q
	logp, logq := math.Log(p), math.Log1p(-p)
	lgN, _ := math.Lgamma(float64(n + 1))
	total := 0.0
	for i := int64(0); i <= n; i++ {
		lgI, _ := math.Lgamma(float64(i + 1))
		lgRest, _ := math.Lgamma(float64(n - i + 1))
		total += math.Exp(lgN - lgI - lgRest + float64(i)*logp + float64(n-i)*logq)
		if total > p {
			return i - 1
		}
	}
	return -1
}

// The duration is exact in ns. Null denotes no finite passing threshold.
// In the original W and snapshot rules a late rejection counts twice.
// The distinct-request version is reported only as a diagnostic.
type confidenceStats struct {
	MaxBad      int64  `json:"p99_max_bad"`
	Bound       *int64 `json:"p99_bound_ns"`
	BoundOK     *int64 `json:"p99_bound_ok_ns"`
	BoundUnique *int64 `json:"p99_bound_unique_ns"`
	ExceedNonOK int64  `json:"exceed_non_ok"`
	samples     sampleTape
}

// Closed-loop sample counts are unknown until the end. Keep a bounded
// buffer per measured class and spill completed blocks to an unlinked file
// in the trusted output directory. No sorting or rank search during load.
type sampleTape struct {
	buf            []byte
	spill          *os.File
	dir            string
	err            error
	largest        uint64
	count, refused int64
}

const blockBytes = 512 << 10

func (s *sampleTape) add(ns int64, ok bool) {
	if s.err != nil {
		return
	}
	if ns < 0 {
		s.err = fmt.Errorf("negative measured latency")
		return
	}
	if s.buf == nil {
		s.buf = make([]byte, 0, blockBytes)
	}
	if len(s.buf) == cap(s.buf) {
		if err := s.flush(); err != nil {
			s.err = err
			return
		}
	}
	s.largest = max(s.largest, uint64(ns))
	word := uint64(ns) << 1
	if !ok {
		word |= 1
		s.refused++
	}
	s.buf = binary.LittleEndian.AppendUint64(s.buf, word)
	s.count++
}

func (s *sampleTape) flush() error {
	if s.spill == nil {
		f, err := os.CreateTemp(s.dir, ".idload-samples-*")
		if err != nil {
			return err
		}
		s.spill = f
		if err := os.Remove(f.Name()); err != nil {
			return err
		}
	}
	_, err := s.spill.Write(s.buf)
	s.buf = s.buf[:0]
	return err
}

// Select the zero-based rank from largest to smallest by refining the
// matching prefix 16 bits per pass. Extra space is independent of n.
func (s *sampleTape) selectNS(rank int64, okOnly bool) (*int64, error) {
	var prefix, mask uint64
	bins := make([]int64, 1<<16)
	for shift := max(0, bits.Len64(s.largest)-1) / 16 * 16; shift >= 0; shift -= 16 {
		clear(bins)
		if s.spill != nil {
			if _, err := s.spill.Seek(0, io.SeekStart); err != nil {
				return nil, err
			}
		}
		for remaining := s.count; remaining > 0; {
			n := min(remaining, int64(cap(s.buf)/8))
			buf := s.buf[:8*n]
			if s.spill != nil {
				if _, err := io.ReadFull(s.spill, buf); err != nil {
					return nil, err
				}
			}
			for len(buf) != 0 {
				word := binary.LittleEndian.Uint64(buf)
				ns := word >> 1
				if (!okOnly || word&1 == 0) && ns&mask == prefix {
					bins[uint16(ns>>shift)]++
				}
				buf = buf[8:]
			}
			remaining -= n
		}
		i := len(bins) - 1
		for i >= 0 && rank >= bins[i] {
			rank -= bins[i]
			i--
		}
		if i < 0 {
			return nil, fmt.Errorf("missing latency sample")
		}
		prefix |= uint64(i) << shift
		mask |= uint64(0xffff) << shift
	}
	ns := int64(prefix)
	return &ns, nil
}

func (c *confidenceStats) finish(n, timeouts, ok int64) error {
	s := &c.samples
	if s.spill != nil {
		defer s.spill.Close()
	}
	if s.err != nil {
		return s.err
	}
	if s.count+timeouts != n || s.count-s.refused != ok {
		return fmt.Errorf("inconsistent sample counts")
	}
	c.MaxBad = maxBad99(n)
	// Timeouts exceed every finite threshold. A passing duration must be
	// at least the (remaining budget + 1)-th largest answer, including ties.
	budget := c.MaxBad - timeouts
	if budget < 0 {
		return nil
	}
	if s.spill != nil {
		if err := s.flush(); err != nil {
			return err
		}
	}
	var err error
	c.Bound, err = s.selectNS(budget, false)
	if err != nil {
		return err
	}
	if s.refused == 0 {
		c.BoundOK, c.BoundUnique = c.Bound, c.Bound
	} else if budget >= s.refused {
		c.BoundOK, err = s.selectNS(budget-s.refused, false)
		if err != nil {
			return err
		}
		c.BoundUnique, err = s.selectNS(budget-s.refused, true)
	}
	return err
}
