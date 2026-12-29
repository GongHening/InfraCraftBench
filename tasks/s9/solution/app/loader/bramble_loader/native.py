# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""ctypes binding to lib/libbramble_native.so with a pure-Python fallback."""
import ctypes
import hashlib
import logging
import mmap
import os

log = logging.getLogger("bramble_loader.native")
_lib = None
_tried = False


def _candidates():
    explicit = os.environ.get("BRAMBLE_NATIVE_LIB")
    if explicit:
        yield explicit
    here = os.path.dirname(os.path.abspath(__file__))
    yield os.path.join(here, "..", "..", "lib", "libbramble_native.so")
    yield os.path.join(here, "libbramble_native.so")


def library():
    """Returns the loaded native library or None."""
    global _lib, _tried
    if _tried:
        return _lib
    _tried = True
    for path in _candidates():
        if not os.path.isfile(path):
            continue
        try:
            lib = ctypes.CDLL(path, use_errno=True)
        except OSError as error:
            log.warning("cannot load %s: %s", path, error)
            continue
        lib.bn_sha256_range.argtypes = [ctypes.c_int, ctypes.c_long, ctypes.c_long, ctypes.c_char_p]
        lib.bn_sha256_range.restype = ctypes.c_int
        lib.bn_map_file.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_long)]
        lib.bn_map_file.restype = ctypes.c_void_p
        lib.bn_unmap.argtypes = [ctypes.c_void_p, ctypes.c_long]
        lib.bn_unmap.restype = ctypes.c_int
        _lib = lib
        break
    return _lib


class Mapping:
    """A read-only mapping of one whole file."""

    def __init__(self, path):
        self.path = path
        self._addr = None
        self._mmap = None
        self.length = 0
        lib = library()
        if lib is not None:
            length = ctypes.c_long(0)
            addr = lib.bn_map_file(os.fsencode(path), ctypes.byref(length))
            if addr is None and length.value == 0 and ctypes.get_errno() not in (0,):
                raise OSError(ctypes.get_errno(), "bn_map_file failed", path)
            self._addr, self.length = addr, length.value
            if addr is None:
                self.view = memoryview(b"")
            else:
                array = (ctypes.c_ubyte * self.length).from_address(addr)
                self.view = memoryview(array).toreadonly()
            return
        with open(path, "rb") as handle:
            size = os.fstat(handle.fileno()).st_size
            if size == 0:
                self.view = memoryview(b"")
                return
            self._mmap = mmap.mmap(handle.fileno(), 0, prot=mmap.PROT_READ)
            self.length = size
            self.view = memoryview(self._mmap)

    def close(self):
        view, self.view = self.view, memoryview(b"")
        view.release()
        if self._addr is not None:
            library().bn_unmap(self._addr, self.length)
            self._addr = None
        if self._mmap is not None:
            self._mmap.close()
            self._mmap = None


def sha256_file(path, size):
    """Hex digest of the first `size` bytes, or None when the native helper fails."""
    lib = library()
    if lib is None:
        digest = hashlib.sha256()
        with open(path, "rb") as handle:
            remaining = size
            while remaining > 0:
                block = handle.read(min(remaining, 1 << 20))
                if not block:
                    return None
                digest.update(block)
                remaining -= len(block)
        return digest.hexdigest()
    out = ctypes.create_string_buffer(32)
    fd = os.open(path, os.O_RDONLY)
    try:
        rc = lib.bn_sha256_range(fd, 0, size, out)
    finally:
        os.close(fd)
    if rc != 0:
        return None
    return out.raw.hex()
