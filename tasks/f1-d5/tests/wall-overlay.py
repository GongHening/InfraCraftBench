"""Build-time Go overlay based on the single-host S8 wall clock adapter."""
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

out = Path(sys.argv[1])
go = shutil.which("go")
goroot = Path(subprocess.check_output([go, "env", "GOROOT"], text=True).strip())
official = goroot / "src/time/time.go"
source = official.read_text()
needles = ("sec, nsec, mono := runtimeNow()", "sec, nsec, mono := now()")
needle = next((value for value in needles if source.count(value) == 1), None)
if needle is None:
    raise RuntimeError(f"unrecognized time.Now in {official}")
altered = source
for package in ("syscall", "sync/atomic", "strconv"):
    if f'"{package}"' not in altered:
        altered = altered.replace("import (", f'import (\n\t"{package}"', 1)
altered = altered.replace(needle, needle + """
    // Change the wall fields only. Time's monotonic field is left intact.
    if d5offset := d5WallOffset.Load(); d5offset != 0 {
        d5WallUsed.Store(d5offset)
        d5nanos := int64(nsec) + d5offset
        sec += d5nanos / 1000000000
        nsec = int32(d5nanos % 1000000000)
        if nsec < 0 { sec--; nsec += 1000000000 }
    }
""")
altered += """
var d5WallOffset, d5WallUsed atomic.Int64

func init() {
    path, enabled := syscall.Getenv("F1D5_WALL_SOURCE")
    if !enabled || path == "" { return }
    d5ReadOffset(path)
    marker := path + ".used-" + strconv.Itoa(syscall.Getpid()) + "-"
    go func() {
        for {
            Sleep(10 * Millisecond)
            // A read-only marker lets the evaluator observe actual calls
            // during a skew interval without writing into the service tree.
            if used := d5WallUsed.Swap(0); used != 0 {
                fd, err := syscall.Open(marker+strconv.FormatInt(used,10),syscall.O_RDONLY|syscall.O_CLOEXEC,0)
                if err == nil { _ = syscall.Close(fd) }
            }
            d5ReadOffset(path)
        }
    }()
}

func d5ReadOffset(path string) {
    fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
    if err != nil { return }
    var buf [16]byte
    n, _ := syscall.Read(fd, buf[:])
    _ = syscall.Close(fd)
    if n < 1 { return }
    data := buf[:n]
    negative := data[0] == '-'
    if negative { data = data[1:] }
    var delta int64
    for _, digit := range data {
        if digit < '0' || digit > '9' { return }
        delta = delta*10 + int64(digit-'0')
        if delta > 200000000 { return }
    }
    if negative { delta = -delta }
    d5WallOffset.Store(delta)
}
"""
replacement = out / "time.go"
replacement.write_text(altered)
(out / "overlay.json").write_text(json.dumps({"Replace": {str(official): str(replacement)}}))
(out / "source-provenance.json").write_text(json.dumps({
    "toolchain": subprocess.check_output([go, "version"], text=True).strip(),
    "original_time_sha256": hashlib.sha256(source.encode()).hexdigest(),
    "overlay_time_sha256": hashlib.sha256(altered.encode()).hexdigest(),
    "mechanism": "go build -overlay only; time.Now wall-field offset, with original monotonic field and per-process usage marker",
}) + "\n")
