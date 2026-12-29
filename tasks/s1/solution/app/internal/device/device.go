// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Package device measures filesystem calls issued by RocksDB on the data mount.
package device

/*
#cgo LDFLAGS: -ldl
#define _GNU_SOURCE
#include <stdlib.h>
#include <dlfcn.h>
static int attach(const char *p) {
    int (*fn)(const char *) = dlsym(RTLD_DEFAULT,"s1_monitor_attach");
    return fn ? fn(p) : -1;
}
static void snapshot(void *p) {
    void (*fn)(void *) = dlsym(RTLD_DEFAULT,"s1_monitor_snapshot");
    fn(p);
}
static int probe(int fd) {
    int (*fn)(int) = dlsym(RTLD_DEFAULT,"s1_probe_io");
    return fn(fd);
}
*/
import "C"

import (
    "context"
    "errors"
    "log"
    "os"
    "path/filepath"
    "syscall"
    "time"
    "unsafe"
)

type Sample struct {
    Count uint64
    NS uint64
    Buckets [8]uint64
    Detail [32]uint64
}

type Monitor struct { file *os.File }

func Open(path string) (*Monitor,error) {
    c := C.CString(path)
    defer C.free(unsafe.Pointer(c))
    if C.attach(c) != 0 { return nil, errors.New("data volume instrumentation unavailable") }
    flags := os.O_CREATE|os.O_RDWR
    if os.Getenv("S1_VIRTUAL_FILE_IO")!="1" { flags |= syscall.O_DIRECT }
    file, err := os.OpenFile(filepath.Join(path,".device-health"),flags,0600)
    if err != nil { return nil,err }
    return &Monitor{file},nil
}

func (m *Monitor) Snapshot() (snapshot [3]Sample) {
    C.snapshot(unsafe.Pointer(&snapshot[0]))
    return
}

func (m *Monitor) Probe(ctx context.Context) {
    ticker:=time.NewTicker(400*time.Millisecond)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done(): return
        case <-ticker.C:
            // Isolated replicas no longer receive client reads. Probe the same
            // volume with an aligned direct write, durable flush and direct read.
            if C.probe(C.int(m.file.Fd())) != 0 { log.Print("data-volume health probe failed") }
        }
    }
}

func (m *Monitor) Close() { m.file.Close() }
