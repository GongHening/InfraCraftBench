// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package streamref wraps the stream decoder and the UTF-8 decoder of libsimtok (simtok_stream_*, simtok_utf8_decode) for tests.
//
// It exists because a _test.go file cannot use cgo. The server does not import it: the stream algorithm of the server is
// package textstream, written in Go from tokenizer.md Sections 5 and 6.2, and its tests compare it with the library through this
// package, as an independent implementation of the same card.
package streamref

/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo LDFLAGS: -lsimtok
#include <stdlib.h>
#include "simtok.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"
)

// Lib is a loaded vocabulary of libsimtok.
type Lib struct {
	h *C.simtok
}

// Load reads a merges file.
func Load(mergesPath string) (*Lib, error) {
	cpath := C.CString(mergesPath)
	defer C.free(unsafe.Pointer(cpath))
	var h *C.simtok
	if rc := C.simtok_load(cpath, &h); rc != C.SIMTOK_OK {
		return nil, fmt.Errorf("streamref: load %s: status %d", mergesPath, int(rc))
	}
	return &Lib{h: h}, nil
}

// Close frees the vocabulary; every Stream made from it must be closed first.
func (l *Lib) Close() {
	C.simtok_free(l.h)
	l.h = nil
}

// Utf8Decode is simtok_utf8_decode: the WHATWG decoding with replacement of a complete byte string, as UTF-8.
func (l *Lib) Utf8Decode(in []byte) []byte {
	capacity := 3*len(in) + 1
	out := make([]byte, capacity)
	var p *C.uint8_t
	if len(in) > 0 {
		p = (*C.uint8_t)(unsafe.Pointer(&in[0]))
	}
	n := C.simtok_utf8_decode(p, C.size_t(len(in)), (*C.uint8_t)(unsafe.Pointer(&out[0])), C.size_t(capacity))
	return out[:n]
}

// Stream is a simtok_stream.
type Stream struct {
	s *C.simtok_stream
}

// NewStream makes a stream with the given stop strings (at most 4, each 1 to 32 bytes of valid UTF-8, or the library refuses them).
func (l *Lib) NewStream(stops []string) (*Stream, error) {
	s := C.simtok_stream_new(l.h)
	st := &Stream{s: s}
	if len(stops) == 0 {
		return st, nil
	}
	// The pointer array and the strings are C memory: Go pointers may not be stored in memory that C reads through a pointer.
	ptrs := (**C.uint8_t)(C.malloc(C.size_t(len(stops)) * C.size_t(unsafe.Sizeof(uintptr(0)))))
	lens := (*C.size_t)(C.malloc(C.size_t(len(stops)) * C.size_t(unsafe.Sizeof(C.size_t(0)))))
	defer C.free(unsafe.Pointer(ptrs))
	defer C.free(unsafe.Pointer(lens))
	ptrSlice := unsafe.Slice(ptrs, len(stops))
	lenSlice := unsafe.Slice(lens, len(stops))
	for i, stop := range stops {
		b := C.CBytes([]byte(stop))
		defer C.free(b)
		ptrSlice[i] = (*C.uint8_t)(b)
		lenSlice[i] = C.size_t(len(stop))
	}
	if rc := C.simtok_stream_set_stops(s, ptrs, lens, C.size_t(len(stops))); rc != C.SIMTOK_OK {
		C.simtok_stream_free(s)
		return nil, errors.New("streamref: the library refuses these stop strings")
	}
	return st, nil
}

// Push is simtok_stream_push (the result is copied at once: the library reuses its buffer).
func (s *Stream) Push(tok uint32) string {
	var n C.size_t
	p := C.simtok_stream_push(s.s, C.uint32_t(tok), &n)
	return C.GoStringN((*C.char)(unsafe.Pointer(p)), C.int(n))
}

// Finish is simtok_stream_finish.
func (s *Stream) Finish() string {
	var n C.size_t
	p := C.simtok_stream_finish(s.s, &n)
	return C.GoStringN((*C.char)(unsafe.Pointer(p)), C.int(n))
}

// Stopped is simtok_stream_stopped.
func (s *Stream) Stopped() bool { return C.simtok_stream_stopped(s.s) != 0 }

// Close frees the stream.
func (s *Stream) Close() {
	C.simtok_stream_free(s.s)
	s.s = nil
}
