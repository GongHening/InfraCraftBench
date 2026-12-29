// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package textstream is the text side of a generation: the stream algorithm of tokenizer.md Section 6.2 (held-back bytes of an
// incomplete UTF-8 character, stop strings across tokens, the text released when the generation ends), written in Go from the card.
//
// The text is kept as UTF-8 bytes. The text and every stop string are valid UTF-8, a stop string starts at a character boundary and a
// held-back suffix of the text can only be a prefix of a stop string that ends at a character boundary, so counting bytes gives the
// same results as the card's counting of Unicode scalar values.
//
// A Stream belongs to one request and is not safe for concurrent use. The byte table that New takes is shared and read-only.
package textstream

import (
	"bytes"

	"f2ref/internal/shared"
)

// Stream is the stream algorithm of tokenizer.md Section 6.2 for one generation (it implements shared.TextStream).
type Stream struct {
	tokBytes [][]byte
	stops    [][]byte
	dec      utf8Decoder
	text     []byte // UTF-8 of all text decoded so far
	released int    // bytes of text already returned
	stopped  bool
	finished bool
}

var _ shared.TextStream = (*Stream)(nil)

// New makes the stream of one generation. tokenBytes is indexed by token id (nil for the special tokens, for which a token feeds no
// bytes; so does an id past its end). stops are the stop strings of the request: 0 to 4 non-empty strings of valid UTF-8, already
// checked by the API (an empty one cannot occur; it is ignored here rather than matching at every position).
func New(tokenBytes [][]byte, stops []string) *Stream {
	s := &Stream{tokBytes: tokenBytes}
	for _, st := range stops {
		if st == "" {
			continue
		}
		s.stops = append(s.stops, []byte(st))
	}
	s.dec.reset() // the zero value is NOT a valid decoder state (lower/upper must be 0x80/0xBF)
	return s
}

// Factory returns the constructor of the streams of a vocabulary, in the form that the engine configuration takes.
func Factory(tokenBytes [][]byte) func(stops []string) shared.TextStream {
	return func(stops []string) shared.TextStream { return New(tokenBytes, stops) }
}

func (s *Stream) Stopped() bool { return s.stopped }

// Push decodes one generated token and returns the text that it releases.
func (s *Stream) Push(tok uint32) string {
	if s.stopped || s.finished {
		return ""
	}
	var b []byte
	if int(tok) < len(s.tokBytes) {
		b = s.tokBytes[tok]
	}
	s.decode(b)
	if cut := s.firstStop(); cut >= 0 {
		s.stopped = true
		out := string(s.text[s.released:cut])
		s.released = cut
		return out
	}
	hold := s.holdLen()
	end := len(s.text) - hold
	out := string(s.text[s.released:end])
	s.released = end
	return out
}

// Finish ends the generation (EOS, or after the max_tokens-th token) and returns what is left.
func (s *Stream) Finish() string {
	if s.stopped || s.finished {
		return ""
	}
	s.finished = true
	out := string(s.text[s.released:])
	s.released = len(s.text)
	if s.dec.eof() {
		out += "\uFFFD"
	}
	return out
}

func (s *Stream) decode(b []byte) {
	for _, c := range b {
		s.text = s.dec.push(s.text, c)
	}
}

// firstStop: the earliest start of a stop string in the unreleased text, or -1. An occurrence cannot start before
// `released`: the text from its start would then have been a longer held suffix than the one that was kept.
func (s *Stream) firstStop() int {
	cut := -1
	for _, st := range s.stops {
		if i := bytes.Index(s.text[s.released:], st); i >= 0 && (cut < 0 || s.released+i < cut) {
			cut = s.released + i
		}
	}
	return cut
}

// holdLen: the longest suffix of the unreleased text that is a proper prefix of a stop string.
func (s *Stream) holdLen() int {
	tail := s.text[s.released:]
	best := 0
	for _, st := range s.stops {
		for l := min(len(st)-1, len(tail)); l > best; l-- {
			if bytes.HasSuffix(tail, st[:l]) {
				best = l
				break
			}
		}
	}
	return best
}
