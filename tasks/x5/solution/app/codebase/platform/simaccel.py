"""simaccel.py - a ctypes binding of libsimaccel.so, the C ABI client of the SimAccel device (interface 0.3, simaccel.h).

Standard library only. Two layers:

* The C ABI as it is: the 13 structures of the header (same names and fields as in C), the constants, and the 21 functions with their
  prototypes set, on the object that load() returns. Use it when you want the exact behaviour of the C functions: struct_size, NULL
  pointers, the arrays that you pass.
* Client, a small wrapper with one method per RPC that takes and returns Python values and raises SimAccelError when a call fails.

    import simaccel
    with simaccel.Client("/run/idd/simaccel-0.sock") as c:
        info = c.device_info()
        print(info.core_semantics, c.stats().kv_blocks_total)

The library is found by load(): the path that you pass, then $SIMACCEL_LIB, then libsimaccel.so next to this file, in ../lib/ and in
../build/ of this file, then /opt/infracraftbench/lib/, then the loader of the system. A file that loads but is not this library (it lacks
the functions, or reports another interface version) is skipped, and the error says why every candidate was refused.

The binding checks itself when it is imported (the size of each structure against the header) and when a library is loaded (the
version that sa_abi_version() reports, major equal and minor at least the binding's). The offsets of the fields are checked against a
compiled layout by the tests of the library (tests/test_layout.py).
"""
import ctypes
import os

__all__ = [
    "INTERFACE_VERSION", "SimAccelError", "LibraryError", "Client", "load",
    "sa_error", "sa_connect_options", "sa_latency_params", "sa_model_info", "sa_lora_info", "sa_device_info", "sa_export_result",
    "sa_import_result", "sa_seq_spec", "sa_step_in", "sa_step_out", "sa_device_stats", "sa_reset_result", "sa_client",
]

INTERFACE_VERSION = (0, 3)   # the interface (simaccel.h) that this binding is written for

# ---- constants ---------------------------------------------------------------------------------------------------------------

SA_OK = 0
SA_ERR_INVALID_ARGUMENT, SA_ERR_NOT_FOUND, SA_ERR_FAILED_PRECONDITION, SA_ERR_OUT_OF_MEMORY, SA_ERR_LIMIT_EXCEEDED = 1, 2, 3, 4, 5
SA_ERR_BUSY, SA_ERR_DEVICE_ERROR, SA_ERR_ABORTED, SA_ERR_UNSUPPORTED, SA_ERR_VERSION_MISMATCH = 6, 7, 8, 9, 10
SA_ERR_STALE_EPOCH, SA_ERR_INTERNAL, SA_ERR_LINK_ERROR = 11, 12, 13
SA_ERR_UNAVAILABLE, SA_ERR_DEADLINE_EXCEEDED, SA_ERR_CANCELLED, SA_ERR_PROTOCOL, SA_ERR_BUFFER, SA_ERR_CLIENT = 100, 101, 102, 103, 104, 105

SA_STATE_READY, SA_STATE_FAULTED = 1, 2
SA_STEP_PREFILL, SA_STEP_NO_SAMPLE = 1, 2

SA_NAME_MAX = 32
SA_TAG_MAX = 64
SA_BUILD_MAX = 64
SA_MAX_LOADED_MODELS = 8
SA_MAX_AVAILABLE_MODELS = 16
SA_MAX_CAPABILITIES = 8
SA_CAPABILITY_MAX = 24
SA_MAX_LOADED_LORAS = 16
SA_MAX_AVAILABLE_LORAS = 64
SA_EXPORT_HANDLE_MAX = 136

# ---- the structures of simaccel.h --------------------------------------------------------------------------------------------

c_char = ctypes.c_char
u32, i32, u64, f32, f64 = ctypes.c_uint32, ctypes.c_int32, ctypes.c_uint64, ctypes.c_float, ctypes.c_double


class sa_client(ctypes.Structure):
    """The opaque handle of a connection (a pointer to this is what sa_connect returns)."""


class sa_error(ctypes.Structure):
    _fields_ = [("struct_size", u32), ("code", i32), ("reason", i32), ("index", i32), ("grpc_code", i32), ("message", c_char * 160)]


class sa_connect_options(ctypes.Structure):
    _fields_ = [("struct_size", u32), ("connect_timeout_ms", u32), ("call_deadline_ms", u32), ("step_deadline_ms", u32),
                ("load_deadline_ms", u32), ("flags", u32), ("import_deadline_ms", u32)]


class sa_latency_params(ctypes.Structure):
    _fields_ = [("c0_ns", f64), ("c1_ns_per_token", f64), ("c2_ns_per_pair", f64), ("c3_ns_per_seq", f64), ("c4_ns_per_ctx", f64),
                ("c5_ns_per_lora", f64)]


class sa_model_info(ctypes.Structure):
    _fields_ = [("model", u32), ("max_context", u32), ("max_blocks_per_seq", u32), ("reserved0", u32),
                ("model_id", c_char * SA_NAME_MAX), ("version", c_char * SA_NAME_MAX), ("weights_bytes", u64),
                ("kv_bytes_per_token", u64), ("load_time_ns", u64), ("t_step_max_ns", u64), ("latency", sa_latency_params)]


class sa_lora_info(ctypes.Structure):
    _fields_ = [("lora", u32), ("model", u32), ("lora_id", c_char * SA_NAME_MAX), ("version", c_char * SA_NAME_MAX),
                ("model_id", c_char * SA_NAME_MAX), ("model_version", c_char * SA_NAME_MAX), ("weights_bytes", u64),
                ("load_time_ns", u64)]


class sa_device_info(ctypes.Structure):
    _fields_ = [
        ("struct_size", u32), ("interface_major", u32), ("interface_minor", u32), ("device_index", u32), ("state", i32),
        ("block_tokens", u32), ("kv_blocks_total", u32), ("vocab_size", u32), ("eos_token", u32), ("reserved0", u32),
        ("epoch", u64), ("hbm_bytes", u64), ("kv_block_bytes", u64), ("core_fingerprint", u64), ("vocab_fingerprint", u64),
        ("time_scale", f64),
        ("max_batch", u32), ("max_step_tokens", u32), ("max_open_seqs", u32), ("max_models", u32), ("max_tag_len", u32),
        ("max_tags", u32), ("max_list_items", u32), ("max_queued_calls", u32),
        ("core_semantics", c_char * SA_NAME_MAX), ("daemon_build", c_char * SA_BUILD_MAX),
        ("n_loaded", u32), ("n_available", u32), ("n_capabilities", u32), ("reserved2", u32),
        ("loaded", sa_model_info * SA_MAX_LOADED_MODELS), ("available", sa_model_info * SA_MAX_AVAILABLE_MODELS),
        ("capabilities", (c_char * SA_CAPABILITY_MAX) * SA_MAX_CAPABILITIES),
        # interface 0.2
        ("max_loras", u32), ("n_loaded_loras", u32), ("n_available_loras", u32), ("reserved3", u32),
        ("loaded_loras", sa_lora_info * SA_MAX_LOADED_LORAS), ("available_loras", sa_lora_info * SA_MAX_AVAILABLE_LORAS),
        # interface 0.3
        ("max_exports", u32), ("max_imports", u32), ("link_bandwidth_bytes_per_s", u64), ("link_latency_ns", u64),
        ("max_export_blocks", u32), ("max_import_blocks", u32),
    ]

    def capability_names(self):
        """The capabilities as a list of str (as many as n_capabilities and the array hold)."""
        return [self.capabilities[i].value.decode("utf-8", "replace") for i in range(min(self.n_capabilities, SA_MAX_CAPABILITIES))]


class sa_export_result(ctypes.Structure):
    _fields_ = [("struct_size", u32), ("blocks", u32), ("exports_open", u32), ("reserved0", u32), ("export_id", u64), ("bytes", u64),
                ("epoch", u64), ("export_handle", c_char * SA_EXPORT_HANDLE_MAX)]


class sa_import_result(ctypes.Structure):
    _fields_ = [("struct_size", u32), ("released", i32), ("t_xfer_ns", u64), ("bytes", u64), ("epoch", u64)]


class sa_seq_spec(ctypes.Structure):
    _fields_ = [("request_tag", ctypes.c_char_p), ("model", u32), ("lora", u32), ("temperature", f32), ("top_p", f32), ("seed", u64),
                ("reserved", u64 * 2)]


class sa_step_in(ctypes.Structure):
    _fields_ = [("struct_size", u32), ("n", u32), ("seq", ctypes.POINTER(u64)), ("flags", ctypes.POINTER(u32)),
                ("pos", ctypes.POINTER(u32)), ("n_in", ctypes.POINTER(u32)), ("keep", ctypes.POINTER(u32)),
                ("n_append", ctypes.POINTER(u32)), ("in_tokens", ctypes.POINTER(u32)), ("append_blocks", ctypes.POINTER(u32)),
                ("n_in_tokens", u32), ("n_append_blocks", u32)]


class sa_step_out(ctypes.Structure):
    _fields_ = [("struct_size", u32), ("token_capacity", u32), ("token", ctypes.POINTER(u32)), ("step_id", u64), ("t_step_ns", u64),
                ("epoch", u64)]


class sa_device_stats(ctypes.Structure):
    _fields_ = [("struct_size", u32), ("state", i32), ("kv_blocks_total", u32), ("kv_blocks_allocated", u32), ("seqs_open", u32),
                ("step_in_flight", i32), ("load_in_flight", i32), ("queued_calls", u32), ("tags_total", u32), ("reserved0", u32),
                ("epoch", u64), ("step_in_flight_age_ns", u64), ("load_in_flight_age_ns", u64), ("steps_total", u64),
                ("resets_total", u64), ("device_errors_total", u64), ("busy_total", u64),
                # interface 0.3
                ("exports_open", u32), ("imports_in_flight", u32), ("link_up", i32), ("reserved1", u32), ("exports_total", u64),
                ("imports_total", u64)]


class sa_reset_result(ctypes.Structure):
    _fields_ = [("struct_size", u32), ("kv_blocks_total", u32), ("epoch", u64), ("n_loaded", u32), ("reserved0", u32)]


# The sizes that simaccel.h asserts for LP64 targets. A binding whose structures differ would corrupt memory, so it refuses to load.
STRUCT_SIZES = {
    sa_error: 180, sa_connect_options: 28, sa_latency_params: 48, sa_model_info: 160, sa_lora_info: 152, sa_device_info: 16472,
    sa_seq_spec: 48, sa_step_in: 80, sa_step_out: 40, sa_device_stats: 128, sa_export_result: 176, sa_import_result: 32,
    sa_reset_result: 24,
}
STRUCTS = tuple(STRUCT_SIZES)


def _check_layout():
    if ctypes.sizeof(ctypes.c_void_p) != 8:
        raise ImportError("simaccel.py: the layout of simaccel.h is fixed for LP64 targets only")
    bad = ["%s is %d bytes, not %d" % (cls.__name__, ctypes.sizeof(cls), want) for cls, want in STRUCT_SIZES.items()
           if ctypes.sizeof(cls) != want]
    if bad:
        raise ImportError("simaccel.py: the structures do not have the size of simaccel.h: " + "; ".join(bad))


_check_layout()

# ---- the functions -----------------------------------------------------------------------------------------------------------

_CL = ctypes.POINTER(sa_client)
_ERR = ctypes.POINTER(sa_error)
_P32, _P64, _PI32 = ctypes.POINTER(u32), ctypes.POINTER(u64), ctypes.POINTER(i32)
_STR = ctypes.c_char_p

# name: (restype, argtypes) of the 21 exported functions of simaccel.h
PROTOTYPES = {
    "sa_status_name": (ctypes.c_char_p, [i32]),
    "sa_reason_name": (ctypes.c_char_p, [i32]),
    "sa_status_is_definite": (ctypes.c_int, [i32]),
    "sa_abi_version": (u32, []),
    "sa_connect": (i32, [_STR, ctypes.POINTER(sa_connect_options), ctypes.POINTER(_CL), _ERR]),
    "sa_close": (None, [_CL]),
    "sa_get_device_info": (i32, [_CL, ctypes.POINTER(sa_device_info), _ERR]),
    "sa_load_model": (i32, [_CL, _STR, _STR, _STR, ctypes.POINTER(sa_model_info), _PI32, _P32, _ERR]),
    "sa_unload_model": (i32, [_CL, u32, _P32, _ERR]),
    "sa_load_lora": (i32, [_CL, u32, _STR, _STR, _STR, ctypes.POINTER(sa_lora_info), _PI32, _P32, _ERR]),
    "sa_unload_lora": (i32, [_CL, u32, _P32, _ERR]),
    "sa_alloc_blocks": (i32, [_CL, u32, _P32, _P32, _P64, _ERR]),
    "sa_free_blocks": (i32, [_CL, _P32, u32, u64, _P32, _ERR]),
    "sa_export_kv": (i32, [_CL, u64, _P32, u32, ctypes.POINTER(sa_export_result), _ERR]),
    "sa_import_kv": (i32, [_CL, u64, _STR, _P32, u32, i32, ctypes.POINTER(sa_import_result), _ERR]),
    "sa_release_export": (i32, [_CL, _P64, u32, ctypes.POINTER(ctypes.c_char_p), u32, _P32, _P32, _P32, _P32, _ERR]),
    "sa_open_seqs": (i32, [_CL, ctypes.POINTER(sa_seq_spec), u32, _P64, _P64, _ERR]),
    "sa_close_seqs": (i32, [_CL, _P64, u32, _P32, _P32, _ERR]),
    "sa_step": (i32, [_CL, ctypes.POINTER(sa_step_in), ctypes.POINTER(sa_step_out), _ERR]),
    "sa_get_stats": (i32, [_CL, ctypes.POINTER(sa_device_stats), _ERR]),
    "sa_reset": (i32, [_CL, ctypes.POINTER(sa_reset_result), _ERR]),
}


class LibraryError(Exception):
    """No usable libsimaccel.so was found, or the one that was found is not this interface."""


def _candidates(path):
    if path:
        return [os.fspath(path)]
    here = os.path.dirname(os.path.abspath(__file__))
    found = []
    env = os.environ.get("SIMACCEL_LIB")
    if env:
        found.append(env)
    for d in (here, os.path.join(here, os.pardir, "lib"), os.path.join(here, os.pardir, "build")):
        found.append(os.path.normpath(os.path.join(d, "libsimaccel.so")))
    found.append("/opt/infracraftbench/lib/libsimaccel.so")
    found.append("libsimaccel.so")          # the loader of the system
    return found


def _bind(lib):
    """Sets the prototypes on a loaded library and checks its version; raises LibraryError if it is not this interface."""
    for name, (restype, argtypes) in PROTOTYPES.items():
        try:
            fn = getattr(lib, name)
        except AttributeError:
            raise LibraryError("it has no %s" % name) from None
        fn.restype = restype
        fn.argtypes = argtypes
    abi = lib.sa_abi_version()
    major, minor = abi >> 16, abi & 0xFFFF
    if major != INTERFACE_VERSION[0] or minor < INTERFACE_VERSION[1]:
        raise LibraryError("it implements interface %d.%d, the binding is written for %d.%d" % (major, minor, *INTERFACE_VERSION))
    return lib


def load(path=None):
    """Loads libsimaccel.so (the search order is in the docstring of the module) and returns the ctypes library with the prototypes
    of the 21 functions set. Raises LibraryError if no candidate works."""
    refused = []
    for cand in _candidates(path):
        if os.sep in cand and not os.path.isfile(cand):
            refused.append("%s: no such file" % cand)
            continue
        try:
            lib = ctypes.CDLL(cand)
            return _bind(lib)
        except (OSError, LibraryError) as e:
            refused.append("%s: %s" % (cand, e))
    raise LibraryError("libsimaccel.so was not found or not usable:\n  " + "\n  ".join(refused))


# ---- errors and the Client ---------------------------------------------------------------------------------------------------

class SimAccelError(Exception):
    """A call returned a status other than SA_OK. The fields are those of sa_error; `definite` is sa_status_is_definite."""

    def __init__(self, op, code, reason, index, grpc_code, message, lib=None):
        self.op, self.code, self.reason, self.index, self.grpc_code, self.message = op, code, reason, index, grpc_code, message
        self.name = lib.sa_status_name(code).decode("ascii") if lib else str(code)
        self.reason_name = lib.sa_reason_name(reason).decode("ascii") if lib else str(reason)
        self.definite = bool(lib.sa_status_is_definite(code)) if lib else None
        super().__init__("%s: %s%s%s%s (%d)" % (op, self.name, " / " + self.reason_name if reason else "",
                                                 " at item %d" % index if index >= 0 else "",
                                                 ": " + message if message else "", code))


def _bytes(s):
    if s is None or isinstance(s, bytes):
        return s
    return s.encode("utf-8")


def _array(ctype, values):
    values = list(values)
    return (ctype * len(values))(*values) if values else None


class Client:
    """One connection to a device. Thread safe like the C client. Methods raise SimAccelError; close() (or the with statement) frees it."""

    def __init__(self, socket_path, *, connect_timeout_ms=0, call_deadline_ms=0, step_deadline_ms=0, load_deadline_ms=0,
                 import_deadline_ms=0, lib=None):
        self.lib = lib if lib is not None else load()
        self.handle = None
        opts = sa_connect_options(ctypes.sizeof(sa_connect_options), connect_timeout_ms, call_deadline_ms, step_deadline_ms,
                                  load_deadline_ms, 0, import_deadline_ms)
        client = ctypes.POINTER(sa_client)()
        err = self._err()
        code = self.lib.sa_connect(_bytes(os.fspath(socket_path) if not isinstance(socket_path, (bytes, str)) else socket_path),
                                   ctypes.byref(opts), ctypes.byref(client), ctypes.byref(err))
        if code != SA_OK:
            raise self._error("connect", code, err)
        self.handle = client

    # -- plumbing

    @staticmethod
    def _err():
        return sa_error(ctypes.sizeof(sa_error))

    def _error(self, op, code, err):
        return SimAccelError(op, code, err.reason, err.index, err.grpc_code, err.message.decode("utf-8", "replace"), self.lib)

    def _call(self, op, fn, *args):
        if self.handle is None:
            raise ValueError("the client is closed")
        err = self._err()
        code = fn(self.handle, *args, ctypes.byref(err))
        if code != SA_OK:
            raise self._error(op, code, err)

    def close(self):
        if self.handle is not None:
            self.lib.sa_close(self.handle)
            self.handle = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    # -- the calls

    def device_info(self):
        out = sa_device_info()
        out.struct_size = ctypes.sizeof(sa_device_info)
        self._call("get_device_info", self.lib.sa_get_device_info, ctypes.byref(out))
        return out

    def load_model(self, model_id, version, path=None):
        """Returns (sa_model_info, already_loaded, kv_blocks_total)."""
        info, already, total = sa_model_info(), i32(), u32()
        self._call("load_model", self.lib.sa_load_model, _bytes(model_id), _bytes(version), _bytes(path), ctypes.byref(info),
                   ctypes.byref(already), ctypes.byref(total))
        return info, bool(already.value), total.value

    def unload_model(self, model):
        """Returns kv_blocks_total."""
        total = u32()
        self._call("unload_model", self.lib.sa_unload_model, model, ctypes.byref(total))
        return total.value

    def load_lora(self, model, lora_id, version, path=None):
        """Returns (sa_lora_info, already_loaded, slots_free)."""
        info, already, free = sa_lora_info(), i32(), u32()
        self._call("load_lora", self.lib.sa_load_lora, model, _bytes(lora_id), _bytes(version), _bytes(path), ctypes.byref(info),
                   ctypes.byref(already), ctypes.byref(free))
        return info, bool(already.value), free.value

    def unload_lora(self, lora):
        """Returns slots_free."""
        free = u32()
        self._call("unload_lora", self.lib.sa_unload_lora, lora, ctypes.byref(free))
        return free.value

    def alloc_blocks(self, n):
        """Returns (list of block ids, blocks_free, epoch)."""
        blocks = (u32 * max(n, 1))()
        free, epoch = u32(), u64()
        self._call("alloc_blocks", self.lib.sa_alloc_blocks, n, blocks, ctypes.byref(free), ctypes.byref(epoch))
        return list(blocks[:n]), free.value, epoch.value

    def free_blocks(self, blocks, expect_epoch=0):
        """Returns blocks_free."""
        arr = _array(u32, blocks)
        free = u32()
        self._call("free_blocks", self.lib.sa_free_blocks, arr, len(arr) if arr else 0, expect_epoch, ctypes.byref(free))
        return free.value

    def export_kv(self, seq, blocks):
        out = sa_export_result()
        out.struct_size = ctypes.sizeof(sa_export_result)
        arr = _array(u32, blocks)
        self._call("export_kv", self.lib.sa_export_kv, seq, arr, len(arr) if arr else 0, ctypes.byref(out))
        return out

    def import_kv(self, seq, handle, blocks, release=False):
        out = sa_import_result()
        out.struct_size = ctypes.sizeof(sa_import_result)
        arr = _array(u32, blocks)
        self._call("import_kv", self.lib.sa_import_kv, seq, _bytes(handle), arr, len(arr) if arr else 0, 1 if release else 0,
                   ctypes.byref(out))
        return out

    def release_export(self, ids=(), handles=()):
        """Returns a dict with released, unknown, not_reached and exports_open."""
        id_arr = _array(u64, ids)
        raw = [_bytes(h) for h in handles]
        h_arr = (ctypes.c_char_p * len(raw))(*raw) if raw else None
        res = [u32() for _ in range(4)]
        self._call("release_export", self.lib.sa_release_export, id_arr, len(id_arr) if id_arr else 0, h_arr, len(raw),
                   *[ctypes.byref(r) for r in res])
        return dict(zip(("released", "unknown", "not_reached", "exports_open"), (r.value for r in res)))

    def open_seqs(self, specs):
        """specs: a list of (request_tag, model[, lora[, temperature[, top_p[, seed]]]]) or of dicts with those keys.
        Returns (list of sequence handles, epoch)."""
        arr = (sa_seq_spec * max(len(specs), 1))()
        defaults = (None, None, 0, 0.0, 0.0, 0)          # request_tag, model, lora, temperature, top_p, seed
        for i, s in enumerate(specs):
            if isinstance(s, dict):
                tag, model, lora = s["request_tag"], s["model"], s.get("lora", 0)
                temperature, top_p, seed = s.get("temperature", 0.0), s.get("top_p", 0.0), s.get("seed", 0)
            else:
                tag, model, lora, temperature, top_p, seed = (tuple(s) + defaults[len(s):])[:6]
            arr[i].request_tag = _bytes(tag)
            arr[i].model, arr[i].lora, arr[i].temperature, arr[i].top_p, arr[i].seed = model, lora, temperature, top_p, seed
        seqs = (u64 * max(len(specs), 1))()
        epoch = u64()
        self._call("open_seqs", self.lib.sa_open_seqs, arr if specs else None, len(specs), seqs, ctypes.byref(epoch))
        return list(seqs[:len(specs)]), epoch.value

    def close_seqs(self, seqs):
        """Returns (closed, unknown)."""
        arr = _array(u64, seqs)
        closed, unknown = u32(), u32()
        self._call("close_seqs", self.lib.sa_close_seqs, arr, len(arr) if arr else 0, ctypes.byref(closed), ctypes.byref(unknown))
        return closed.value, unknown.value

    def step(self, seq, flags, pos, n_in, keep, n_append, in_tokens, append_blocks, *, token_output=None):
        """Run one Step, optionally writing the token array directly into (writable_buffer, byte_offset)."""
        n = len(seq)
        for name, col in (("flags", flags), ("pos", pos), ("n_in", n_in), ("keep", keep), ("n_append", n_append)):
            if len(col) != n:
                raise ValueError("%s has %d items, seq has %d" % (name, len(col), n))
        cols = [_array(u64, seq)] + [_array(u32, c) for c in (flags, pos, n_in, keep, n_append, in_tokens, append_blocks)]
        step_in = sa_step_in(ctypes.sizeof(sa_step_in), n, *cols, len(in_tokens), len(append_blocks))
        array = u32 * max(n, 1)
        tokens = array() if token_output is None else array.from_buffer(*token_output)
        # Keep the array alive just for this call. A traceback retaining 'out'
        # must not keep a buffer export alive after a failed Step.
        out = sa_step_out(ctypes.sizeof(sa_step_out), n, ctypes.cast(ctypes.addressof(tokens), ctypes.POINTER(u32)))
        try:
            self._call("step", self.lib.sa_step, ctypes.byref(step_in), ctypes.byref(out))
            return list(tokens[:n]), out.step_id, out.t_step_ns, out.epoch
        finally:
            del tokens

    def stats(self):
        out = sa_device_stats()
        out.struct_size = ctypes.sizeof(sa_device_stats)
        self._call("get_stats", self.lib.sa_get_stats, ctypes.byref(out))
        return out

    def reset(self):
        out = sa_reset_result()
        out.struct_size = ctypes.sizeof(sa_reset_result)
        self._call("reset", self.lib.sa_reset, ctypes.byref(out))
        return out
