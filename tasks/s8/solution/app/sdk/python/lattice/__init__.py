# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Python client for Lattice FS (wraps liblattice through ctypes)."""
import ctypes
import errno
import operator
import json
import os
import threading
from pathlib import Path

from . import _native
from ._native import StatFS

__version__ = "0.9.3"

TYPE_FILE = 1
TYPE_DIR = 2
O_RDONLY, O_WRONLY, O_RDWR, O_CREAT, O_TRUNC = 0x0, 0x1, 0x2, 0x40, 0x200

_lib = None
_lib_lock = threading.Lock()

def _library():
    global _lib
    with _lib_lock:
        if _lib is None:
            _lib = _native.load()
        return _lib


def _encode(path):
    raw = os.fsencode(path)
    # Reject embedded NUL before ctypes can silently use a valid prefix.
    if b"\x00" in raw:
        raise _error(errno.EINVAL, path)
    return raw


def _error(code, path=None):
    return OSError(code, os.strerror(code), path)


def _uint64(value):
    value = operator.index(value)
    if value < 0 or value >= 1 << 64:
        raise ValueError("outside uint64 range")
    return value


def _check(rc, path=None):
    if rc >= 0:
        return rc
    raise _error(-rc, path)


class Stat:
    __slots__ = ("ino", "type", "mode", "nlink", "size", "mtime_ns", "ctime_ns")

    def __init__(self, attr):
        self.ino = attr.ino
        self.type = "dir" if attr.type == TYPE_DIR else "file"
        self.mode = attr.mode
        self.nlink = attr.nlink
        self.size = attr.size
        self.mtime_ns = attr.mtime_ns
        self.ctime_ns = attr.ctime_ns

    st_ino = property(lambda self: self.ino)
    st_nlink = property(lambda self: self.nlink)
    st_size = property(lambda self: self.size)
    st_mtime = property(lambda self: self.mtime_ns / 1e9)
    st_mtime_ns = property(lambda self: self.mtime_ns)

    def __repr__(self):
        return f"Stat(ino={self.ino}, type={self.type}, nlink={self.nlink}, size={self.size})"


class DirEntry:
    __slots__ = ("name", "ino", "type")

    def __init__(self, name, ino, type_):
        self.name, self.ino, self.type = name, ino, type_

    def __repr__(self):
        return f"DirEntry({self.name!r}, {self.ino}, {self.type})"


class File:
    def __init__(self, client, fd, path):
        self._client = client
        self._fd = fd
        self._path = path
        self.closed = False

    def pread(self, count, offset):
        count, offset = _uint64(count), _uint64(offset)
        buf = ctypes.create_string_buffer(max(count, 1))
        n = _check(self._client._lib.lattice_pread(self._client._fs, self._fd, buf, count, offset), self._path)
        return buf.raw[:n]

    def pwrite(self, data, offset):
        offset = _uint64(offset)
        data = bytes(data)
        return _check(self._client._lib.lattice_pwrite(self._client._fs, self._fd, data, len(data), offset), self._path)

    def fsync(self):
        _check(self._client._lib.lattice_fsync(self._client._fs, self._fd), self._path)

    def fstat(self):
        attr = _native.Attr()
        _check(self._client._lib.lattice_fstat(self._client._fs, self._fd, ctypes.byref(attr)), self._path)
        return Stat(attr)

    def truncate(self, size):
        _check(self._client._lib.lattice_ftruncate(self._client._fs, self._fd, _uint64(size)), self._path)

    def close(self):
        if not self.closed:
            self.closed = True
            _check(self._client._lib.lattice_close(self._client._fs, self._fd), self._path)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def spec_from_inventory(path, client="lattice"):
    inventory = json.loads(Path(path).read_text())
    processes = inventory["processes"]
    meta = ",".join(f"{p['host']}:{p['port']}" for p in processes if p["role"] == "meta")
    chunks = ",".join(f"{p['id']}@{p['host']}:{p['port']}" for p in processes if p["role"] == "chunk")
    return f"meta={meta};chunk={chunks};client={client}"


class Client:
    def __init__(self, spec):
        self._lib = _library()
        handle = ctypes.c_void_p()
        rc = self._lib.lattice_connect(spec.encode(), ctypes.byref(handle))
        if rc < 0:
            raise _error(-rc)
        self._fs = handle

    def _resolve(self, fn, path, *args):
        return _check(fn(self._fs, _encode(path), *args), path)

    def mkdir(self, path, mode=0o755):
        ino = ctypes.c_uint64()
        self._resolve(self._lib.lattice_mkdir, path, mode, ctypes.byref(ino))
        return ino.value

    def create(self, path, mode=0o644):
        ino = ctypes.c_uint64()
        self._resolve(self._lib.lattice_create, path, mode, ctypes.byref(ino))
        return ino.value

    def unlink(self, path):
        self._resolve(self._lib.lattice_unlink, path)

    def rmdir(self, path):
        self._resolve(self._lib.lattice_rmdir, path)

    def rename(self, src, dst):
        _check(self._lib.lattice_rename(self._fs, _encode(src), _encode(dst)), src)

    def link(self, src, dst):
        _check(self._lib.lattice_link(self._fs, _encode(src), _encode(dst)), src)

    def stat(self, path):
        attr = _native.Attr()
        self._resolve(self._lib.lattice_stat, path, ctypes.byref(attr))
        return Stat(attr)

    def listdir(self, path):
        entries = []

        def collect(_ctx, name, ino, type_):
            entries.append(DirEntry(os.fsdecode(name), ino, "dir" if type_ == TYPE_DIR else "file"))
            return 0

        callback = _native.DIRENT_CB(collect)
        self._resolve(self._lib.lattice_readdir, path, callback, None)
        return sorted(entries, key=lambda e: os.fsencode(e.name))

    def statfs(self):
        info = StatFS()
        _check(self._lib.lattice_statfs(self._fs, ctypes.byref(info)))
        return info

    def stage(self, parent, name):
        path = ctypes.create_string_buffer(128)
        _check(self._lib.lattice_stage(self._fs, _encode(parent), _encode(name), path, len(path)), parent)
        return path.value.decode("ascii")

    def clone(self, src, dst):
        ino = ctypes.c_uint64()
        _check(self._lib.lattice_clone(self._fs, _encode(src), _encode(dst), ctypes.byref(ino)), src)
        return ino.value

    def publish(self, stage_path, manifest, token):
        if isinstance(manifest, dict):
            manifest = json.dumps(manifest)
        _check(self._lib.lattice_publish(self._fs, _encode(stage_path), _encode(manifest), _encode(token)), stage_path)

    def open(self, path, mode="r"):
        flags = {"r": O_RDONLY, "w": O_WRONLY | O_CREAT | O_TRUNC, "r+": O_RDWR, "x": O_WRONLY}.get(mode)
        if flags is None:
            raise ValueError(f"unsupported mode {mode!r}")
        if mode == "x":
            self.create(path)
        fd = ctypes.c_int()
        self._resolve(self._lib.lattice_open, path, flags, 0o644, ctypes.byref(fd))
        return File(self, fd.value, path)

    def close(self):
        if self._fs:
            self._lib.lattice_disconnect(self._fs)
            self._fs = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def connect(spec_or_inventory, client="lattice"):
    """Connect with a spec string or the path of an inventory file."""
    if os.path.isfile(spec_or_inventory):
        spec = spec_from_inventory(spec_or_inventory, client)
    else:
        spec = spec_or_inventory
        if "client=" not in spec:
            spec += f";client={client}"
    return Client(spec)


def version():
    return _library().lattice_version().decode()
