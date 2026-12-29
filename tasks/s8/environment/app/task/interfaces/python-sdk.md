<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Python SDK card (lattice-python-v2)

Package `lattice` in `sdk/python/lattice/` wraps `lib/liblattice.so` through
`ctypes` (no compiled extension). It must import on CPython 3.11+ with only the
standard library. `LATTICE_LIB` may override the library path; the default is
`<repository>/lib/liblattice.so`.

```python
fs = lattice.connect(spec_or_inventory, client="name")  # spec string or inventory path
fs.mkdir(path, mode=0o755) -> int          # new inode number
fs.create(path, mode=0o644) -> int         # exclusive create, closed immediately
fs.unlink(path); fs.rmdir(path); fs.rename(src, dst); fs.link(src, dst)
fs.stat(path) -> lattice.Stat
fs.listdir(path) -> list[lattice.DirEntry]  # sorted by name (bytes order)
f = fs.open(path, mode)                     # "r", "w" (create+truncate), "r+", "x" (exclusive create)
f.pread(count, offset) -> bytes; f.pwrite(data, offset) -> int
f.fsync(); f.fstat() -> lattice.Stat; f.truncate(size); f.close()   # context manager supported
fs.stage(parent, name) -> str               # v2
fs.clone(src, dst) -> int                 # public file to staged file, returns a fresh inode
fs.publish(stage_path, manifest, token)     # v2; manifest is a dict or JSON str
fs.statfs() -> lattice.StatFS               # v2
fs.close()
```

* `Stat` fields: `ino`, `type` (`"file"` or `"dir"`), `mode`, `nlink`, `size`,
  `mtime_ns`, `ctime_ns` (all Python `int`), plus aliases `st_ino`, `st_nlink`,
  `st_size`, `st_mtime_ns` (exact `int` equal to the C ABI value) and
  `st_mtime` (float seconds, informational only).
* `DirEntry` fields: `name` (str, decoded as UTF-8 with `surrogateescape`), `ino`,
  `type`.
* Offsets, counts, sizes and inode numbers above 2**32 and up to 2**63-1 are passed
  and returned exactly. Values outside the C types raise `ValueError` before any
  call is made.
* Errors raise `OSError(e, os.strerror(e), path)` where `e` is the negated C ABI
  return value of that very call. The resulting class is whatever CPython selects
  for `e` (for example `FileNotFoundError`, `FileExistsError`, `IsADirectoryError`,
  `NotADirectoryError`, `PermissionError`, `TimeoutError` for `ETIMEDOUT`, plain
  `OSError` for `ENOTEMPTY`, `ESTALE`, `EBUSY`, `EINVAL`).
* Reject embedded NUL bytes in clone arguments with `OSError(EINVAL, ...)`
  before passing either path to `ctypes`. A valid prefix must have no effect.
* The SDK never reads `ctypes.get_errno()` or `errno` to decide an error.
* All deadline and retry rules of `errno.md` are implemented once in the C++ core;
  the Python layer adds no retries of its own.
