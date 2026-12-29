// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"bytes"
	"unicode/utf8"

	"f2ref/internal/shared"
)

// refStream is the stream algorithm of tokenizer.md Section 6.2 for the tests of the engine (the production implementation is
// internal/textstream; the engine only sees shared.TextStream). It is written from the card: a WHATWG UTF-8 decoder in
// replacement mode, the earliest stop string, the longest held suffix.
type refStream struct {
	tokBytes [][]byte
	stops    [][]byte
	dec      refDecoder
	text     []byte
	released int
	stopped  bool
	finished bool
}

func newRefStream(tokBytes [][]byte, stops []string) *refStream {
	s := &refStream{tokBytes: tokBytes}
	for _, st := range stops {
		s.stops = append(s.stops, []byte(st))
	}
	s.dec.reset()
	return s
}

func (s *refStream) Stopped() bool { return s.stopped }

func (s *refStream) Push(tok uint32) string {
	if s.stopped || s.finished {
		return ""
	}
	var b []byte
	if int(tok) < len(s.tokBytes) {
		b = s.tokBytes[tok]
	}
	for _, c := range b {
		s.text = s.dec.push(s.text, c)
	}
	cut := -1
	for _, st := range s.stops {
		if i := bytes.Index(s.text[s.released:], st); i >= 0 && (cut < 0 || s.released+i < cut) {
			cut = s.released + i
		}
	}
	if cut >= 0 {
		s.stopped = true
		out := string(s.text[s.released:cut])
		s.released = cut
		return out
	}
	tail := s.text[s.released:]
	held := 0
	for _, st := range s.stops {
		for l := min(len(st)-1, len(tail)); l > held; l-- {
			if bytes.HasSuffix(tail, st[:l]) {
				held = l
				break
			}
		}
	}
	end := len(s.text) - held
	out := string(s.text[s.released:end])
	s.released = end
	return out
}

func (s *refStream) Finish() string {
	if s.stopped || s.finished {
		return ""
	}
	s.finished = true
	out := string(s.text[s.released:])
	s.released = len(s.text)
	if s.dec.eof() {
		out += "�"
	}
	return out
}

type refDecoder struct {
	cp           rune
	needed, seen int
	lower, upper byte
}

func (d *refDecoder) reset() { d.cp, d.needed, d.seen, d.lower, d.upper = 0, 0, 0, 0x80, 0xBF }

func (d *refDecoder) push(out []byte, b byte) []byte {
	for {
		if d.needed == 0 {
			switch {
			case b <= 0x7F:
				return append(out, b)
			case b >= 0xC2 && b <= 0xDF:
				d.needed, d.cp = 1, rune(b&0x1F)
			case b >= 0xE0 && b <= 0xEF:
				if b == 0xE0 {
					d.lower = 0xA0
				} else if b == 0xED {
					d.upper = 0x9F
				}
				d.needed, d.cp = 2, rune(b&0x0F)
			case b >= 0xF0 && b <= 0xF4:
				if b == 0xF0 {
					d.lower = 0x90
				} else if b == 0xF4 {
					d.upper = 0x8F
				}
				d.needed, d.cp = 3, rune(b&0x07)
			default:
				return append(out, "�"...)
			}
			return out
		}
		if b < d.lower || b > d.upper {
			d.reset()
			out = append(out, "�"...)
			continue
		}
		d.lower, d.upper = 0x80, 0xBF
		d.cp = d.cp<<6 | rune(b&0x3F)
		d.seen++
		if d.seen == d.needed {
			out = utf8.AppendRune(out, d.cp)
			d.reset()
		}
		return out
	}
}

func (d *refDecoder) eof() bool {
	if d.needed == 0 {
		return false
	}
	d.reset()
	return true
}

// byteTokens is the table of a vocabulary of single-byte tokens only: token 16+b has the byte b, 0..15 have none.
func byteTokens() [][]byte {
	t := make([][]byte, 32768)
	for b := 0; b < 256; b++ {
		t[16+b] = []byte{byte(b)}
	}
	return t
}

func refFactory(tb [][]byte) func(stops []string) shared.TextStream {
	return func(stops []string) shared.TextStream { return newRefStream(tb, stops) }
}
