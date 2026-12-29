// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package simtok is the cgo binding of libsimtok, the tokenizer of the F2 family (interfaces/tokenizer.md, interfaces/simtok.h).
//
// What the server takes from the library: the vocabulary (merges file), the fingerprint that GetDeviceInfo must agree with, the byte
// table of the tokens (the input of package textstream), and encode_chat, which turns messages into prompt tokens. The stream
// algorithm of tokenizer.md Section 6.2 is NOT taken from the library: package textstream implements it in Go.
//
// A Tokenizer is immutable after Load and may be used by any number of goroutines. The include/simtok.h of this package is a byte
// copy of interfaces/simtok.h (scripts/gen_stubs.sh --check compares them).
package simtok

/*
#cgo CFLAGS: -I${SRCDIR}/include
#cgo LDFLAGS: -lsimtok
#include <stdlib.h>
#include "simtok.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"unsafe"

	"f2ref/internal/shared"
)

// ErrRole is returned by EncodeChat for a role other than system, user or assistant (tokenizer.md Section 7).
var ErrRole = errors.New("simtok: unknown role")

// ErrClosed is returned by EncodeChat after Close.
var ErrClosed = errors.New("simtok: tokenizer is closed")

// The role strings that simtok_message wants as NUL-terminated C strings. They are copied into the C buffer of every call, after the
// message array.
const roleChars = "system\x00user\x00assistant\x00"

const (
	roleSystemOff    = 0
	roleUserOff      = len("system\x00")
	roleAssistantOff = len("system\x00user\x00")
)

// firstCap bounds the output buffer of the first simtok_encode_chat call. A prompt longer than this is encoded a second time with
// the exact size (the call is snprintf-style); every prompt that the context limit lets through is far below it.
const firstCap = 16384

// Tokenizer is a loaded vocabulary.
type Tokenizer struct {
	mu       sync.RWMutex // read-held by EncodeChat; Close takes it for writing, so a handle is never freed under a running call
	h        *C.simtok    // nil after Close
	vocab    int
	fp       uint64
	tokBytes [][]byte // the bytes of every token, copied out of the library at Load
}

// Load reads a merges file (tokenizer.md Section 2) and builds the byte table.
func Load(mergesPath string) (*Tokenizer, error) {
	cpath := C.CString(mergesPath)
	defer C.free(unsafe.Pointer(cpath))
	var h *C.simtok
	if rc := C.simtok_load(cpath, &h); rc != C.SIMTOK_OK {
		return nil, fmt.Errorf("simtok: load %s: %w", mergesPath, statusError(rc))
	}
	t := &Tokenizer{h: h, vocab: int(C.simtok_vocab_size(h)), fp: uint64(C.simtok_vocab_fingerprint(h))}
	t.tokBytes = buildTable(h, t.vocab)
	return t, nil
}

// buildTable copies the bytes of every token into one backing array and returns one slice per token id. The special tokens (and any
// token without bytes) get a nil slice. The slices have no spare capacity, so an append by a caller cannot touch the next token.
func buildTable(h *C.simtok, vocab int) [][]byte {
	buf := make([]byte, 0, 1<<19)
	offs := make([]int, vocab+1)
	for id := 0; id < vocab; id++ {
		offs[id] = len(buf)
		var p *C.uint8_t
		n := C.simtok_token_bytes(h, C.uint32_t(id), &p)
		if n != ^C.size_t(0) && n > 0 { // (size_t)-1: id out of range
			buf = append(buf, unsafe.Slice((*byte)(unsafe.Pointer(p)), int(n))...)
		}
	}
	offs[vocab] = len(buf)
	table := make([][]byte, vocab)
	for id := range table {
		if offs[id+1] > offs[id] {
			table[id] = buf[offs[id]:offs[id+1]:offs[id+1]]
		}
	}
	return table
}

// Close frees the library handle. It is idempotent; the byte table stays valid. EncodeChat fails with ErrClosed afterwards.
func (t *Tokenizer) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.h != nil {
		C.simtok_free(t.h)
		t.h = nil
	}
}

// Fingerprint is the vocabulary fingerprint of tokenizer.md Section 8 (the value GetDeviceInfo reports as vocab_fingerprint).
func (t *Tokenizer) Fingerprint() uint64 { return t.fp }

// VocabSize is the number of token ids (32768 for simtok v0).
func (t *Tokenizer) VocabSize() int { return t.vocab }

// TokenBytes returns the bytes of every token, indexed by id: VocabSize entries, nil for the special tokens 0..15 (which have no
// bytes). The table is shared and read-only.
func (t *Tokenizer) TokenBytes() [][]byte { return t.tokBytes }

// EncodeChat applies the chat template and tokenizes (tokenizer.md Section 7). The length of the result is the prompt_tokens of a
// request. A role other than system, user or assistant gives ErrRole. Contents are tokenized as bytes: they may hold U+0000 and are
// not validated. It may be called by any number of goroutines at once.
func (t *Tokenizer) EncodeChat(msgs []shared.Message) ([]uint32, error) {
	return t.encodeChat(msgs, firstCap)
}

func (t *Tokenizer) encodeChat(msgs []shared.Message, maxFirstCap int) ([]uint32, error) {
	// The roles are checked here as Go strings: the C side compares NUL-terminated strings, so "user\x00x" would pass for "user".
	total := 0
	for _, m := range msgs {
		switch m.Role {
		case "system", "user", "assistant":
		default:
			return nil, ErrRole
		}
		total += len(m.Content)
	}

	// One C allocation holds the message array, the role strings and all contents; nothing in it points into Go memory, as cgo
	// requires for structures that C reads through pointers.
	msgSize := int(unsafe.Sizeof(C.simtok_message{}))
	arrBytes := len(msgs) * msgSize
	base := C.malloc(C.size_t(arrBytes + len(roleChars) + total + 1))
	if base == nil {
		return nil, errors.New("simtok: out of memory")
	}
	defer C.free(base)
	rest := unsafe.Slice((*byte)(unsafe.Add(base, arrBytes)), len(roleChars)+total+1)
	copy(rest, roleChars)
	pos := len(roleChars)
	arr := unsafe.Slice((*C.simtok_message)(base), len(msgs))
	for i, m := range msgs {
		off := roleSystemOff
		switch m.Role {
		case "user":
			off = roleUserOff
		case "assistant":
			off = roleAssistantOff
		}
		arr[i].role = (*C.char)(unsafe.Pointer(&rest[off]))
		arr[i].content = (*C.uint8_t)(unsafe.Pointer(&rest[pos])) // never NULL: the buffer has a spare byte at its end
		arr[i].content_len = C.size_t(len(m.Content))
		pos += copy(rest[pos:], m.Content)
	}

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.h == nil {
		return nil, ErrClosed
	}
	capacity := max(1, min(total+2*len(msgs)+2, maxFirstCap)) // a token covers at least one byte, so this fits all but huge prompts
	for {
		out := make([]uint32, capacity)
		var n C.size_t
		rc := C.simtok_encode_chat(t.h, (*C.simtok_message)(base), C.size_t(len(msgs)), (*C.uint32_t)(unsafe.Pointer(&out[0])),
			C.size_t(capacity), &n)
		if rc == C.SIMTOK_ERR_ROLE { // cannot happen after the check above; kept so that the sentinel is returned as it is
			return nil, ErrRole
		}
		if rc != C.SIMTOK_OK {
			return nil, fmt.Errorf("simtok: encode_chat: %w", statusError(rc))
		}
		if int(n) > capacity { // snprintf style: the result needs more room; encode again with the exact size
			capacity = int(n)
			continue
		}
		if capacity-int(n) > 1024 { // do not keep a large buffer alive for a short prompt
			return slices.Clone(out[:n]), nil
		}
		return out[:n:n], nil
	}
}

func statusError(rc C.simtok_status) error {
	switch rc {
	case C.SIMTOK_ERR_IO:
		return errors.New("the merges file cannot be read")
	case C.SIMTOK_ERR_FORMAT:
		return errors.New("the merges file is malformed")
	case C.SIMTOK_ERR_ARG:
		return errors.New("bad argument")
	case C.SIMTOK_ERR_ROLE:
		return ErrRole
	}
	return fmt.Errorf("status %d", int(rc))
}
