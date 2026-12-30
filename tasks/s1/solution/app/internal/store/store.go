// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package store owns the Rust/RocksDB handle; C memory never escapes a call.
package store

/*
#cgo CFLAGS: -I${SRCDIR}/../../interfaces
#cgo LDFLAGS: -L${SRCDIR}/../../engine/target/release -lharborstone_storage -lrocksdb -lstdc++ -lpthread -ldl -lm
#include <stdlib.h>
#include "storage.h"
*/
import "C"

import (
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"
)

// ErrMissing says that a key has no value.
var ErrMissing = errors.New("missing")

// callers is how many calls can be in the engine at the same time. Each one keeps a thread until the
// disk has answered, and a slow disk must not use up the threads that the process may have.
const callers = 64

// DB is an open volume. Its methods can be used concurrently, except for Close.
type DB struct {
	handle unsafe.Pointer
	turns  chan struct{}
}

// Row is one key of a volume. In a write, a row without a value deletes its key.
type Row struct {
	Key   string
	Value []byte
}

// Open opens the volume in a directory, which is created on first use.
func Open(path string) (*DB, error) {
	name := C.CString(path)
	defer C.free(unsafe.Pointer(name))
	message := make([]byte, 2048)
	handle := C.s1_open(name, (*C.char)(unsafe.Pointer(&message[0])), C.size_t(len(message)))
	if handle == nil {
		return nil, fmt.Errorf("RocksDB open: %s", C.GoString((*C.char)(unsafe.Pointer(&message[0]))))
	}
	return &DB{handle: handle, turns: make(chan struct{}, callers)}, nil
}

// enter waits for a turn, which lasts until leave is called.
func (d *DB) enter() (leave func()) {
	d.turns <- struct{}{}
	return func() { <-d.turns }
}

// Close must be the last call. Every other one has returned by then.
func (d *DB) Close() {
	C.s1_close(d.handle)
	d.handle = nil
}

func pointer(b []byte) *C.uchar {
	if len(b) == 0 {
		return nil
	}
	return (*C.uchar)(unsafe.Pointer(&b[0]))
}

// Get returns the value of a key, or ErrMissing.
func (d *DB) Get(key string) ([]byte, error) {
	defer d.enter()()
	k := []byte(key)
	var value *C.uchar
	var size C.size_t
	switch C.s1_get(d.handle, pointer(k), C.size_t(len(k)), &value, &size) {
	case 0:
		defer C.s1_free(value, size)
		return C.GoBytes(unsafe.Pointer(value), C.int(size)), nil
	case 1:
		return nil, ErrMissing
	default:
		return nil, errors.New("storage read failed")
	}
}

// Write applies all rows or none of them, and returns when they are durable.
func (d *DB) Write(rows ...Row) error {
	defer d.enter()()
	batch := C.s1_batch()
	for _, row := range rows {
		key := []byte(row.Key)
		if row.Value == nil {
			C.s1_batch_delete(batch, pointer(key), C.size_t(len(key)))
		} else {
			C.s1_batch_put(batch, pointer(key), C.size_t(len(key)), pointer(row.Value), C.size_t(len(row.Value)))
		}
	}
	if C.s1_write(d.handle, batch) != 0 {
		return errors.New("storage write failed")
	}
	return nil
}

// Page returns the next rows with a prefix behind the given key, in key order. There can be fewer
// than the limit before the end, but none only at the end.
func (d *DB) Page(prefix, after string, limit int) ([]Row, error) {
	defer d.enter()()
	p, a := []byte(prefix), []byte(after)
	var page *C.uchar
	var size C.size_t
	if C.s1_scan_page(d.handle, pointer(p), C.size_t(len(p)), pointer(a), C.size_t(len(a)), C.size_t(limit), &page, &size) != 0 {
		return nil, errors.New("storage scan failed")
	}
	defer C.s1_free(page, size)
	data := C.GoBytes(unsafe.Pointer(page), C.int(size))
	var rows []Row
	for len(data) > 0 {
		value := 8 + int(binary.BigEndian.Uint32(data))
		end := value + int(binary.BigEndian.Uint32(data[4:]))
		rows = append(rows, Row{Key: string(data[8:value]), Value: data[value:end:end]})
		data = data[end:]
	}
	return rows, nil
}
