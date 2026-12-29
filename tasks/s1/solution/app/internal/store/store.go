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

var ErrMissing = errors.New("missing")

type DB struct { handle unsafe.Pointer }

func Open(path string) (*DB, error) {
    cp := C.CString(path)
    defer C.free(unsafe.Pointer(cp))
    message := make([]byte, 2048)
    handle := C.s1_open(cp, (*C.char)(unsafe.Pointer(&message[0])), C.size_t(len(message)))
    if handle == nil { return nil, fmt.Errorf("RocksDB open: %s", C.GoString((*C.char)(unsafe.Pointer(&message[0])))) }
    return &DB{handle: handle}, nil
}

func (d *DB) Close() { C.s1_close(d.handle); d.handle = nil }
func bytesPointer(b []byte) *C.uchar {
    if len(b) == 0 { return nil }
    return (*C.uchar)(unsafe.Pointer(&b[0]))
}

func (d *DB) Get(key string) ([]byte, error) {
    k := []byte(key)
    var out *C.uchar
    var size C.size_t
    rc := C.s1_get(d.handle, bytesPointer(k), C.size_t(len(k)), &out, &size)
    if rc == 1 { return nil, ErrMissing }
    if rc != 0 { return nil, errors.New("storage read failed") }
    defer C.s1_free(out, size)
    if uint64(size) > 256*1024*1024 { return nil, errors.New("storage result too large") }
    return C.GoBytes(unsafe.Pointer(out), C.int(size)), nil
}

func (d *DB) PutPair(key string, value []byte, session string, sessionValue []byte) error {
    k, sk := []byte(key), []byte(session)
    // Records are JSON and never empty. Empty session disables the second put.
    if C.s1_put_pair(d.handle, bytesPointer(k), C.size_t(len(k)), bytesPointer(value), C.size_t(len(value)),
        bytesPointer(sk), C.size_t(len(sk)), bytesPointer(sessionValue), C.size_t(len(sessionValue))) != 0 {
        return errors.New("storage atomic sync write failed")
    }
    return nil
}

func (d *DB) Scan(prefix string) (map[string][]byte, error) {
    p := []byte(prefix)
    var out *C.uchar
    var n C.size_t
    if C.s1_scan(d.handle, bytesPointer(p), C.size_t(len(p)), &out, &n) != 0 { return nil, errors.New("scan failed or exceeds 256 MiB") }
    return decodePage(out,n)
}

func (d *DB) Page(prefix, after string) (map[string][]byte,error) {
    p,a := []byte(prefix),[]byte(after)
    var out *C.uchar
    var n C.size_t
    if C.s1_scan_page(d.handle,bytesPointer(p),C.size_t(len(p)),bytesPointer(a),C.size_t(len(a)),&out,&n) != 0 {
        return nil, errors.New("page scan failed")
    }
    return decodePage(out,n)
}

func (d *DB) Delete(key string) error {
    k:=[]byte(key)
    if C.s1_delete(d.handle,bytesPointer(k),C.size_t(len(k))) != 0 { return errors.New("delete failed") }
    return nil
}

func decodePage(out *C.uchar,n C.size_t) (map[string][]byte,error) {
    defer C.s1_free(out, n)
    b := C.GoBytes(unsafe.Pointer(out), C.int(n))
    result := make(map[string][]byte)
    for len(b) > 0 {
        if len(b) < 8 { return nil, errors.New("bad scan header") }
        kl, vl := int(binary.BigEndian.Uint32(b[:4])), int(binary.BigEndian.Uint32(b[4:8]))
        b = b[8:]
        if kl > len(b) || vl > len(b)-kl { return nil, errors.New("bad scan lengths") }
        result[string(b[:kl])] = append([]byte(nil), b[kl:kl+vl]...)
        b = b[kl+vl:]
    }
    return result, nil
}

func (d *DB) Timing(op int) (uint64, uint64) {
    return uint64(C.s1_calls(d.handle, C.int(op))), uint64(C.s1_elapsed_ns(d.handle, C.int(op)))
}
