"""Inject the container clock into Linux's Go time.Now while preserving monotonic time."""
import json
from pathlib import Path
import subprocess

tmp = Path("/tmp/s8-go")
tmp.mkdir()
go = subprocess.check_output(["which", "go"], text=True).strip()
goroot = Path(subprocess.check_output([go, "env", "GOROOT"], text=True).strip())
official = goroot / "src/time/time.go"
source = official.read_text()
needle = "sec, nsec, mono := runtimeNow()"
if needle not in source:
    needle = "sec, nsec, mono := now()"
if source.count(needle) != 1:
    raise RuntimeError(f"unrecognized time.Now in {official}")
imports = ('syscall', 'sync/atomic')
altered = source
for package in imports:
    if f'"{package}"' not in altered:
        altered = altered.replace("import (", f'import (\n\t"{package}"', 1)
altered = altered.replace(needle, needle + """
    delta := s8WallDelta.Load()
    if delta != 0 {
        total := int64(nsec) + delta
        sec += total / 1000000000
        nsec = int32(total % 1000000000)
        if nsec < 0 { sec--; nsec += 1000000000 }
    }
""")
altered += """
var s8WallDelta atomic.Int64

func init() {
    if _, enabled := syscall.Getenv("S8_VIRTUAL_WALL"); !enabled { return }
    s8ReadWallOffset()
    go func() {
        for {
            Sleep(10 * Millisecond)
            s8ReadWallOffset()
        }
    }()
}

func s8ReadWallOffset() {
    fd, err := syscall.Open("/run/wall-offset", syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
    if err != nil { return }
    var text [64]byte
    count, _ := syscall.Read(fd, text[:])
    _ = syscall.Close(fd)
    var delta int64
    for _, digit := range text[:max(0, count)] {
        if digit >= '0' && digit <= '9' {
            delta = delta*10 + int64(digit-'0')
        }
    }
    if count > 0 && text[0] == '-' { delta = -delta }
    s8WallDelta.Store(delta)
}
"""
patched = tmp / "time.go"
patched.write_text(altered)
overlay = tmp / "overlay.json"
overlay.write_text(json.dumps({"Replace": {str(official): str(patched)}}))
wrapper = tmp / "go"
wrapper.write_text(f'''#!/bin/sh
if [ "$1" = build ]; then
    shift
    exec {go} build -overlay={overlay} "$@"
fi
exec {go} "$@"
''')
wrapper.chmod(0o755)
