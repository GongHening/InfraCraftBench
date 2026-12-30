"""ctypes binding of the device core (libsimaccel.so, core/include/simaccel_core.h): the structures with the sizes of the
header's static assertions, the prototypes of the functions the oracle calls, and the check that the library is the core the
oracle was written for (API version 0.2 or a later minor, SAC_SEMANTICS "simaccel-core/v0", built-in self-test).

API 0.2 extended sac_dev_config at its end (max_loras, reserved1: 112 -> 120 bytes) and API 0.3 again (max_exports, max_imports:
128 bytes, then max_export_blocks and max_import_blocks: 136 bytes). sac_dev_config_init writes the whole structure of the library's
own header whatever struct_size holds, so the binding has the 136-byte structure and room for more: a shorter one would be overrun.
A library of API 0.1 is refused before anything is called.
"""
from __future__ import annotations

import ctypes as C
import threading

from .errors import CoreError, InstallationError

u8, u32, u64, i32, f32, f64 = C.c_uint8, C.c_uint32, C.c_uint64, C.c_int32, C.c_float, C.c_double
P = C.POINTER

SAC_OK = 0
SAC_ERR_INVALID_ARGUMENT = 1
SAC_STEP_PREFILL, SAC_STEP_NO_SAMPLE = 1, 2
SAC_DEV_FLAG_PUBLIC_SALT = 1
SAC_DEFAULT_BLOCK_TOKENS = 16
SAC_DEFAULT_MAX_STEP_TOKENS = 8192
API_MAJOR, API_MINOR_MIN = 0, 2
SEMANTICS = "simaccel-core/v0"
SAC_NAME_MAX = 32                                        # bytes of a model_id, version or lora_id with the terminating NUL


class SacErr(C.Structure):
    _fields_ = [("code", i32), ("reason", i32), ("index", i32), ("message", C.c_char * 96)]


class VocabDesc(C.Structure):
    _fields_ = [("struct_size", u32), ("n_tokens", u32), ("n_special", u32), ("eos_token", u32),
                ("offsets", P(u32)), ("bytes", P(u8))]


class LatencyParams(C.Structure):
    _fields_ = [("c0_ns", f64), ("c1_ns_per_token", f64), ("c2_ns_per_pair", f64), ("c3_ns_per_seq", f64),
                ("c4_ns_per_ctx", f64), ("c5_ns_per_lora", f64)]


class ModelSpec(C.Structure):
    _fields_ = [("struct_size", u32), ("model_id", C.c_char * 32), ("version", C.c_char * 32),
                ("weights_bytes", u64), ("kv_bytes_per_token", u64), ("max_context", u32), ("reserved0", u32),
                ("load_time_ns", u64), ("latency", LatencyParams)]


class LoraSpec(C.Structure):
    """sac_lora_spec: an adapter release of a loaded base model (API 0.2)."""
    _fields_ = [("struct_size", u32), ("model", u32), ("lora_id", C.c_char * SAC_NAME_MAX), ("version", C.c_char * SAC_NAME_MAX),
                ("weights_bytes", u64), ("load_time_ns", u64)]


class DevConfig(C.Structure):
    _fields_ = [("struct_size", u32), ("device_index", u32), ("hbm_bytes", u64), ("block_tokens", u32),
                ("max_batch", u32), ("max_step_tokens", u32), ("max_open_seqs", u32), ("max_models", u32),
                ("max_tags", u32), ("max_list_items", u32), ("flags", u32), ("salt", u8 * 16),
                ("vocab", C.c_void_p), ("latency", C.c_void_p), ("latency_user", C.c_void_p),
                ("time_scale", f64), ("epoch0", u64), ("seq0", u64),
                ("max_loras", u32), ("reserved1", u32),                 # API 0.2: adapter slots
                ("max_exports", u32), ("max_imports", u32),             # API 0.3: KV transfer (the oracle uses none)
                ("max_export_blocks", u32), ("max_import_blocks", u32)]


CONFIG_ROOM = 2048                                       # bytes of memory for sac_dev_config_init (below)


class ConfigBuffer(C.Structure):
    """Memory for sac_dev_config_init, which writes the whole sac_dev_config of the library's own header: the 136 bytes of API 0.3,
    more if a later minor appended fields (it did three times already: 112 bytes in API 0.1, 120 in API 0.2, 128 and then 136 in
    API 0.3). `cfg` is the API 0.3 view of the first bytes;
    the rest is room that the library may fill and that must be wiped with the rest (the configuration holds the salt)."""
    _fields_ = [("cfg", DevConfig), ("room", u8 * (CONFIG_ROOM - C.sizeof(DevConfig)))]


class DevInfo(C.Structure):
    _fields_ = [("struct_size", u32), ("device_index", u32), ("state", i32), ("step_in_flight", i32),
                ("epoch", u64), ("hbm_bytes", u64), ("kv_block_bytes", u64), ("block_tokens", u32),
                ("kv_blocks_total", u32), ("kv_blocks_free", u32), ("seqs_open", u32), ("n_models", u32),
                ("vocab_size", u32), ("eos_token", u32), ("max_batch", u32), ("max_step_tokens", u32),
                ("max_open_seqs", u32), ("max_models", u32), ("max_tags", u32), ("max_list_items", u32),
                ("load_in_flight", i32), ("vocab_fingerprint", u64), ("time_scale", f64)]


class SeqSpec(C.Structure):
    _fields_ = [("request_tag", C.c_char_p), ("model", u32), ("lora", u32), ("temperature", f32),
                ("top_p", f32), ("seed", u64), ("reserved", u64 * 2)]


class StepIn(C.Structure):
    _fields_ = [("struct_size", u32), ("n", u32), ("seq", P(u64)), ("flags", P(u32)), ("pos", P(u32)),
                ("n_in", P(u32)), ("keep", P(u32)), ("n_append", P(u32)), ("in_tokens", P(u32)),
                ("append_blocks", P(u32)), ("n_in_tokens", u32), ("n_append_blocks", u32)]


class StepOut(C.Structure):
    _fields_ = [("struct_size", u32), ("reserved0", u32), ("token", P(u32)), ("entry_ns", P(u64)),
                ("entry_tag", P(u32)), ("step_id", u64), ("t_step_ns", u64), ("digest_blocks_hit", u64),
                ("digest_blocks_computed", u64), ("digest_slots_hashed", u64), ("tables_built", u64)]


class DevStats(C.Structure):
    _fields_ = [("struct_size", u32), ("state", i32), ("step_in_flight", i32), ("kv_blocks_total", u32),
                ("kv_blocks_allocated", u32), ("seqs_open", u32), ("tags_total", u32), ("load_in_flight", i32),
                ("epoch", u64), ("steps_total", u64), ("prefill_tokens_total", u64), ("decode_tokens_total", u64),
                ("tokens_produced_total", u64), ("device_ns_total", u64), ("device_ns_spec", u64),
                ("device_ns_sys", u64), ("resets_total", u64), ("device_errors_total", u64), ("busy_total", u64)]


# The sizes of the static assertions at the end of simaccel_core.h (LP64).
HEADER_SIZES = {SacErr: 108, VocabDesc: 32, LatencyParams: 48, ModelSpec: 152, DevConfig: 136, DevInfo: 112,
                SeqSpec: 48, StepIn: 80, StepOut: 80, DevStats: 120, LoraSpec: 88}
for _t, _n in HEADER_SIZES.items():
    if C.sizeof(_t) != _n:                               # not an assert: python -O must not remove it
        raise ImportError(f"ctypes layout of {_t.__name__} is {C.sizeof(_t)} bytes, the header says {_n}")

_SPEC_STRUCT_SIZE = C.sizeof(ModelSpec)
LORA_SPEC_STRUCT_SIZE = C.sizeof(LoraSpec)


def raise_core(call: str, rc: int, err: SacErr):
    raise CoreError(call, err.code if err.code else rc, err.reason, err.index,
                    err.message.decode("ascii", "replace"))


class Core:
    """A loaded core library with its prototypes. Instances are shared by all oracles of a process (see get_core)."""

    def __init__(self, path: str):
        self.path = path
        try:
            lib = C.CDLL(path)
        except OSError as e:
            raise InstallationError(f"cannot load the core library {path!r}: {e}") from None
        self.lib = lib
        try:
            lib.sac_api_version.restype = u32          # looked up first: a library of API 0.1 has this one, and is told its version
            lib.sac_api_version.argtypes = []
            version = lib.sac_api_version()
        except AttributeError as e:
            raise InstallationError(f"{path!r} is not the SimAccel core library: {e}") from None
        if (version >> 16) != API_MAJOR or (version & 0xFFFF) < API_MINOR_MIN:
            raise InstallationError(f"{path!r}: core API version {version >> 16}.{version & 0xFFFF}, "
                                    f"this oracle needs {API_MAJOR}.{API_MINOR_MIN} or a compatible later minor")
        try:
            self._prototypes(lib)
        except AttributeError as e:
            raise InstallationError(f"{path!r} is not the SimAccel core library: {e}") from None
        self.api_version = (version >> 16, version & 0xFFFF)
        self.semantics = lib.sac_semantics().decode("ascii", "replace")
        if self.semantics != SEMANTICS:
            raise InstallationError(f"{path!r}: core semantics {self.semantics!r}, this oracle needs {SEMANTICS!r}")
        report = C.create_string_buffer(256)
        if lib.sac_selftest(report, len(report)) != SAC_OK:
            raise InstallationError(f"{path!r}: the self-test of the core fails: "
                                    f"{report.value.decode('ascii', 'replace')} (a build that fuses multiply-adds does)")
        self.fingerprint = lib.sac_core_fingerprint()

    @staticmethod
    def _prototypes(L) -> None:                          # (sac_api_version has its prototype already: __init__ asks it first)
        L.sac_semantics.restype = C.c_char_p
        L.sac_semantics.argtypes = []
        L.sac_core_fingerprint.restype = u64
        L.sac_core_fingerprint.argtypes = []
        L.sac_selftest.restype = i32
        L.sac_selftest.argtypes = [C.c_char_p, C.c_size_t]
        L.sac_dev_salt.restype = None
        L.sac_dev_salt.argtypes = [P(u8)]
        L.sac_vocab_create.restype = i32
        L.sac_vocab_create.argtypes = [P(VocabDesc), P(C.c_void_p), P(SacErr)]
        L.sac_vocab_destroy.restype = None
        L.sac_vocab_destroy.argtypes = [C.c_void_p]
        L.sac_vocab_size.restype = u32
        L.sac_vocab_size.argtypes = [C.c_void_p]
        L.sac_vocab_eos.restype = u32
        L.sac_vocab_eos.argtypes = [C.c_void_p]
        L.sac_vocab_prewarm.restype = i32
        L.sac_vocab_prewarm.argtypes = [C.c_void_p]
        L.sac_vocab_fingerprint.restype = u64
        L.sac_vocab_fingerprint.argtypes = [C.c_void_p]
        L.sac_builtin_model.restype = i32
        L.sac_builtin_model.argtypes = [C.c_char_p, C.c_char_p, P(ModelSpec)]
        L.sac_dev_config_init.restype = None
        L.sac_dev_config_init.argtypes = [P(DevConfig)]
        L.sac_dev_create.restype = i32
        L.sac_dev_create.argtypes = [P(DevConfig), P(C.c_void_p), P(SacErr)]
        L.sac_dev_destroy.restype = None
        L.sac_dev_destroy.argtypes = [C.c_void_p]
        L.sac_dev_get_info.restype = i32
        L.sac_dev_get_info.argtypes = [C.c_void_p, P(DevInfo)]
        L.sac_dev_get_stats.restype = i32
        L.sac_dev_get_stats.argtypes = [C.c_void_p, P(DevStats)]
        L.sac_dev_load_model.restype = i32
        L.sac_dev_load_model.argtypes = [C.c_void_p, P(ModelSpec), P(u32), P(i32), P(SacErr)]
        L.sac_dev_alloc_blocks.restype = i32
        L.sac_dev_alloc_blocks.argtypes = [C.c_void_p, u32, P(u32), P(SacErr)]
        L.sac_dev_free_blocks.restype = i32
        L.sac_dev_free_blocks.argtypes = [C.c_void_p, P(u32), u32, u64, P(SacErr)]
        L.sac_dev_open_seqs.restype = i32
        L.sac_dev_open_seqs.argtypes = [C.c_void_p, P(SeqSpec), u32, P(u64), P(SacErr)]
        L.sac_dev_close_seqs.restype = i32
        L.sac_dev_close_seqs.argtypes = [C.c_void_p, P(u64), u32, P(u32), P(u32), P(SacErr)]
        L.sac_dev_step.restype = i32
        L.sac_dev_step.argtypes = [C.c_void_p, P(StepIn), P(StepOut), P(SacErr)]
        L.sac_dev_reset.restype = i32
        L.sac_dev_reset.argtypes = [C.c_void_p, P(SacErr)]
        # API 0.2: adapters
        L.sac_dev_max_loras.restype = u32
        L.sac_dev_max_loras.argtypes = [C.c_void_p]
        L.sac_dev_load_lora.restype = i32
        L.sac_dev_load_lora.argtypes = [C.c_void_p, P(LoraSpec), P(u32), P(i32), P(SacErr)]
        L.sac_dev_unload_lora.restype = i32
        L.sac_dev_unload_lora.argtypes = [C.c_void_p, u32, P(SacErr)]

    def builtin_model(self, family: str, version: str):
        """The ModelSpec of the built-in table for (family, version), or None if the table has no such release."""
        spec = ModelSpec()
        spec.struct_size = _SPEC_STRUCT_SIZE
        rc = self.lib.sac_builtin_model(family.encode("ascii"), version.encode("ascii"), C.byref(spec))
        return spec if rc == SAC_OK else None


_cores: dict[str, Core] = {}
_cores_lock = threading.Lock()


def get_core(path: str) -> Core:
    """One Core per library file and process (the checks of a library run once)."""
    with _cores_lock:
        c = _cores.get(path)
        if c is None:
            c = _cores[path] = Core(path)
        return c
