# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""ctypes declarations for liblattice (C ABI version 2)."""
import ctypes
import os
from pathlib import Path


class Attr(ctypes.Structure):
    _fields_ = [
        ("ino", ctypes.c_uint64),
        ("type", ctypes.c_uint32),
        ("mode", ctypes.c_uint32),
        ("nlink", ctypes.c_uint64),
        ("size", ctypes.c_uint64),
        ("mtime_ns", ctypes.c_int64),
        ("ctime_ns", ctypes.c_int64),
    ]


class StatFS(ctypes.Structure):
    _fields_ = [
        ("capacity_bytes", ctypes.c_uint64),
        ("physical_used_bytes", ctypes.c_uint64),
        ("logical_bytes", ctypes.c_uint64),
        ("reclaimable_bytes", ctypes.c_uint64),
        ("files", ctypes.c_uint64),
    ]


DIRENT_CB = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, ctypes.c_char_p, ctypes.c_uint64, ctypes.c_uint32)


def default_library_path():
    override = os.environ.get("LATTICE_LIB")
    if override:
        return Path(override)
    return Path(__file__).resolve().parents[3] / "lib" / "liblattice.so"


def load(path=None):
    lib = ctypes.CDLL(str(path or default_library_path()))
    fs = ctypes.c_void_p
    lib.lattice_connect.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)]
    lib.lattice_connect.restype = ctypes.c_int
    lib.lattice_disconnect.argtypes = [fs]
    lib.lattice_disconnect.restype = None
    lib.lattice_version.argtypes = []
    lib.lattice_version.restype = ctypes.c_char_p
    for name in ("lattice_mkdir", "lattice_create"):
        getattr(lib, name).argtypes = [fs, ctypes.c_char_p, ctypes.c_uint32, ctypes.POINTER(ctypes.c_uint64)]
        getattr(lib, name).restype = ctypes.c_int
    for name in ("lattice_unlink", "lattice_rmdir"):
        getattr(lib, name).argtypes = [fs, ctypes.c_char_p]
        getattr(lib, name).restype = ctypes.c_int
    for name in ("lattice_rename", "lattice_link"):
        getattr(lib, name).argtypes = [fs, ctypes.c_char_p, ctypes.c_char_p]
        getattr(lib, name).restype = ctypes.c_int
    lib.lattice_stat.argtypes = [fs, ctypes.c_char_p, ctypes.POINTER(Attr)]
    lib.lattice_stat.restype = ctypes.c_int
    lib.lattice_readdir.argtypes = [fs, ctypes.c_char_p, DIRENT_CB, ctypes.c_void_p]
    lib.lattice_readdir.restype = ctypes.c_int
    lib.lattice_open.argtypes = [fs, ctypes.c_char_p, ctypes.c_int, ctypes.c_uint32, ctypes.POINTER(ctypes.c_int)]
    lib.lattice_open.restype = ctypes.c_int
    for name in ("lattice_close", "lattice_fsync"):
        getattr(lib, name).argtypes = [fs, ctypes.c_int]
        getattr(lib, name).restype = ctypes.c_int
    lib.lattice_pread.argtypes = [fs, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint64, ctypes.c_uint64]
    lib.lattice_pread.restype = ctypes.c_int64
    lib.lattice_pwrite.argtypes = [fs, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint64, ctypes.c_uint64]
    lib.lattice_pwrite.restype = ctypes.c_int64
    lib.lattice_fstat.argtypes = [fs, ctypes.c_int, ctypes.POINTER(Attr)]
    lib.lattice_fstat.restype = ctypes.c_int
    lib.lattice_ftruncate.argtypes = [fs, ctypes.c_int, ctypes.c_uint64]
    lib.lattice_ftruncate.restype = ctypes.c_int
    lib.lattice_stage.argtypes = [fs, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t]
    lib.lattice_stage.restype = ctypes.c_int
    lib.lattice_clone.argtypes = [fs, ctypes.c_char_p, ctypes.c_char_p, ctypes.POINTER(ctypes.c_uint64)]
    lib.lattice_clone.restype = ctypes.c_int
    lib.lattice_publish.argtypes = [fs, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p]
    lib.lattice_publish.restype = ctypes.c_int
    lib.lattice_statfs.argtypes = [fs, ctypes.POINTER(StatFS)]
    lib.lattice_statfs.restype = ctypes.c_int
    return lib
