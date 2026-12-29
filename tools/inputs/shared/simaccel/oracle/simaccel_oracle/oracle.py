"""The oracle: the expected output of one request, computed with the device core and no daemon.

Procedure (simaccel.md section 15, tokenizer.md section 6.2):

  1. a sac_vocab is built from the byte table of the simtok vocabulary (once per process and vocabulary file) and, for a
     long-lived Oracle, its 200 Zipf tables are built (`sac_vocab_prewarm`);
  2. an Oracle owns one device whose HBM is sized for the longest sequence its model allows (weights + enough KV blocks for
     max_context tokens, from the core's model table and the block size), with the model loaded; the salt is the public dev salt
     (SAC_DEV_FLAG_PUBLIC_SALT) or the run salt it was given, which the device copies and the Oracle wipes at once. With an
     adapter (`lora`, `lora_version`: interface 0.2) the device has one adapter slot, the adapter release is loaded on the model,
     and every sequence is bound to it, which puts sac_version_id("lora", name, version) into the hash chain of every slot; an
     adapter takes no HBM and needs no weights here, so any release name of the grammar of simaccel.md 2.1 works;
  3. a request opens one sequence, prefills the prompt in chunks of at most max_step_tokens (8192) tokens, every chunk but the
     last with NO_SAMPLE, then decodes token by token; every sampled token goes to the simtok stream, which holds back text that
     may become a stop string or an incomplete character and cuts at the first completed stop string;
  4. it ends at EOS, at the token that completes a stop string, or at the max_tokens-th token; the sequence is closed and its
     blocks are freed, so one Oracle serves any number of requests with the same results as a fresh one.

`Oracle.run` returns the object of the card:
    {"prompt_tokens": m, "tokens": [...], "text": "...", "completion_tokens": len(tokens), "finish_reason": "stop"|"length"}
"""
from __future__ import annotations

import array
import ctypes as C
import os
import re
import threading
from collections.abc import Mapping

from . import params, paths
from .core import (LORA_SPEC_STRUCT_SIZE, SAC_DEFAULT_BLOCK_TOKENS, SAC_DEFAULT_MAX_STEP_TOKENS, SAC_DEV_FLAG_PUBLIC_SALT,
                   SAC_OK, SAC_STEP_NO_SAMPLE, SAC_STEP_PREFILL, ConfigBuffer, Core, DevInfo, DevStats, LoraSpec, SacErr,
                   SeqSpec, StepIn, StepOut, VocabDesc, get_core, raise_core, u8, u32, u64)
from .errors import (BadInputError, ContextError, InstallationError, InternalError, SaltError, UnknownModelError,
                     UsageError)

P = C.POINTER
TAG = b"sys:oracle"                                      # the tag of the device work of the oracle (work of no client request)
MAX_STOPS, MAX_STOP_BYTES = 4, 32                        # tokenizer.md, section 6.2
MAX_CHAT_BYTES = 64 << 20
_MODEL_NAME = re.compile(r"[A-Za-z0-9._-]{1,63}")
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,30}")   # simaccel.md 2.1: 1 to 31 bytes of [A-Za-z0-9._-], the first one alphanumeric
LORA_WEIGHTS_BYTES = 128 << 20                           # an adapter of the device (simaccel.md 2.1): 128 MiB of weights ...
LORA_LOAD_TIME_NS = 64_000_000                           # ... and 64 ms to load; the core only reports both, no output depends on them


# ---------------------------------------------------------------------------------------------------------------------
class _Vocab:
    """The simtok tokenizer of one merges file and the sac_vocab built from its byte table. Immutable once built, shared by
    all oracles of the process (the core allows one vocabulary for any number of devices and threads)."""

    def __init__(self, core: Core, merges_path: str):
        simtok = paths.import_simtok()
        self.core = core
        self.merges_path = merges_path
        try:
            self.tok = simtok.load(merges_path)
        except (OSError, simtok.SimtokError) as e:
            raise InstallationError(f"cannot load the vocabulary {merges_path!r}: {e}") from None
        tok = self.tok
        self.n_tokens, self.n_special, self.eos = tok.vocab_size, tok.n_special, tok.eos_id
        parts = [tok.token_bytes(i) for i in range(self.n_special, self.n_tokens)]
        offsets = array.array("I", [0])
        assert offsets.itemsize == 4
        total = 0
        for b in parts:
            total += len(b)
            offsets.append(total)
        blob = b"".join(parts)
        off_c = (u32 * len(offsets)).from_buffer(offsets)
        bytes_c = (u8 * max(1, len(blob))).from_buffer_copy(blob or b"\0")
        desc = VocabDesc(C.sizeof(VocabDesc), self.n_tokens, self.n_special, self.eos,
                         C.cast(off_c, P(u32)), C.cast(bytes_c, P(u8)))
        handle, err = C.c_void_p(), SacErr()
        if core.lib.sac_vocab_create(C.byref(desc), C.byref(handle), C.byref(err)) != SAC_OK:
            raise InstallationError(f"the core refuses the vocabulary {merges_path!r}: {err.message.decode('ascii', 'replace')}")
        self.handle = handle
        fp = core.lib.sac_vocab_fingerprint(handle)
        if fp != tok.vocab_fingerprint:
            raise InstallationError(f"vocabulary fingerprint differs: core {fp:016x}, simtok {tok.vocab_fingerprint:016x}")
        self.fingerprint = fp
        self._prewarmed = False
        self._lock = threading.Lock()

    def prewarm(self) -> None:
        with self._lock:
            if not self._prewarmed:
                if self.core.lib.sac_vocab_prewarm(self.handle) != SAC_OK:
                    raise InstallationError("the core cannot build the sampling tables (out of memory)")
                self._prewarmed = True


_vocabs: dict = {}
_vocabs_lock = threading.Lock()


def _get_vocab(core: Core, merges_path: str) -> _Vocab:
    key = (core.path, os.path.realpath(merges_path))
    with _vocabs_lock:
        v = _vocabs.get(key)
        if v is None:
            v = _vocabs[key] = _Vocab(core, merges_path)
        return v


# ---------------------------------------------------------------------------------------------------------------------
def check_stops(stop) -> list:
    """The stop strings of a request as a list of str, checked against the limits of tokenizer.md section 6.2: at most 4,
    each non-empty, valid UTF-8 and at most 32 bytes."""
    if stop is None:
        return []
    if isinstance(stop, str):
        stop = [stop]
    try:
        stops = list(stop)
    except TypeError:
        raise BadInputError("stop must be a string or a list of strings") from None
    if len(stops) > MAX_STOPS:
        raise BadInputError(f"at most {MAX_STOPS} stop strings are allowed, got {len(stops)}")
    for s in stops:
        if not isinstance(s, str):
            raise BadInputError("a stop string must be a string")
        try:
            raw = s.encode("utf-8")
        except UnicodeEncodeError:
            raise BadInputError("a stop string is not valid UTF-8") from None
        if not raw:
            raise BadInputError("a stop string must not be empty")
        if len(raw) > MAX_STOP_BYTES:
            raise BadInputError(f"a stop string is {len(raw)} bytes, at most {MAX_STOP_BYTES} are allowed")
    return stops


def check_lora(lora, lora_version, flags: bool = False):
    """The adapter release of a request: None if neither argument is given, else the pair (lora, lora_version). The two go
    together (both or neither: UsageError, exit status 2) and each is a name of the grammar of simaccel.md 2.1, 1 to 31 characters of
    A-Z a-z 0-9 . _ - with the first one a letter or digit (BadInputError, exit status 4). `flags` words the messages for the
    command line (--lora, --lora-version). The oracle does not know which adapter releases a device has: any such name works."""
    names = ("--lora", "--lora-version") if flags else ("lora", "lora_version")
    if lora is None and lora_version is None:
        return None
    if lora is None or lora_version is None:
        raise UsageError(f"{names[0]} and {names[1]} go together: give both or neither")
    for what, value in zip(names, (lora, lora_version)):
        if not isinstance(value, str) or _NAME.fullmatch(value) is None:
            raise BadInputError(f"{what} {_show(value)} is not a name: 1 to 31 characters of A-Z a-z 0-9 . _ -, the first one "
                                f"a letter or a digit")
    return lora, lora_version


class Oracle:
    """The oracle for one model release and one salt. Not tied to a request: call `run` as often as you like (calls are
    serialized by a lock; use one Oracle per thread for parallelism). `close()` destroys the device, which wipes its keys.

        o = Oracle("sim-7b-v1")                          # the public dev salt
        o = Oracle("sim-7b-v1", salt=bytes_16)           # a run salt: 16 bytes, never all zero
        o.run(prompt_tokens=[1, 5, 40, 7, 6], max_tokens=16)
        o.run(messages=[{"role": "user", "content": "Hi"}], temperature="0.7", top_p="0.9", seed=7, stop=["\\n\\n"])

    Parameters of the constructor
      model        a release of the device model table, "<family>-<version>", for example "sim-7b-v1"
      salt         None for the public dev salt, else 16 bytes (bytes or bytearray; the caller keeps and wipes its own copy)
      vocab_path   the simtok merges file; default: see paths.py
      lib_path     the core library; default: see paths.py
      prewarm      build the 200 Zipf tables of the vocabulary now (about 0.5 s, once per process) so that no request pays for
                   them; the command line, which serves one request, does not
      max_context  the context length of the model, for tests and for variants of the model table; default: the table's
                   (8192). Requests that fit both contexts give the same output
      prefill_chunk  tokens per prefill Step; default and maximum: the device's max_step_tokens (8192). The output does not
                   depend on it (chunk invariance); it exists so that the chunked path can be tested on short prompts
      lora, lora_version  the release of an adapter of the model, for example "lora-alpha" and "v1" (interface 0.2): both or
                   neither (UsageError), each a name of the grammar of simaccel.md 2.1 (BadInputError). Every request then runs
                   with that adapter, and its output differs from the model's own; `check_lora` is the check. Attributes
                   `lora` and `lora_version` hold them (None without an adapter)
    """

    def __init__(self, model: str, salt=None, *, vocab_path=None, lib_path=None, prewarm: bool = True,
                 max_context=None, prefill_chunk=None, lora=None, lora_version=None):
        self._lock = threading.RLock()
        self._dev = C.c_void_p()
        self._closed = False
        self._broken = False
        self.model = model
        self.lora, self.lora_version = check_lora(lora, lora_version) or (None, None)
        self._lora = 0                                   # the handle of the adapter on the device, 0 without one
        core = get_core(lib_path or paths.find_core_library())
        self._core = core
        self._v = _get_vocab(core, vocab_path or paths.find_vocab())
        family, version, spec = self._resolve_model(core, model)
        if max_context is not None:
            if isinstance(max_context, bool) or not isinstance(max_context, int) or not 1 <= max_context <= 65536:
                raise BadInputError("max_context must be an integer in [1, 65536]")
            spec.max_context = max_context
        self.max_context = spec.max_context
        self.block_tokens = SAC_DEFAULT_BLOCK_TOKENS
        self._blocks_per_seq = -(-spec.max_context // self.block_tokens)
        hbm = spec.weights_bytes + self._blocks_per_seq * self.block_tokens * spec.kv_bytes_per_token
        if prewarm:
            self._v.prewarm()
        self._create_device(salt, hbm, spec)
        info = self._info()
        if info.kv_blocks_total < self._blocks_per_seq:
            self.close()
            raise InternalError(f"the device has {info.kv_blocks_total} blocks, a sequence of {spec.max_context} tokens needs "
                                f"{self._blocks_per_seq}")
        self.chunk = min(SAC_DEFAULT_MAX_STEP_TOKENS, info.max_step_tokens)
        if prefill_chunk is not None:
            if isinstance(prefill_chunk, bool) or not isinstance(prefill_chunk, int) or not 1 <= prefill_chunk <= info.max_step_tokens:
                self.close()
                raise BadInputError(f"prefill_chunk must be an integer in [1, {info.max_step_tokens}]")
            self.chunk = prefill_chunk
        self.vocab_size = info.vocab_size
        self.eos = info.eos_token
        self.vocab_fingerprint = self._v.fingerprint
        self.core_fingerprint = core.fingerprint
        self.library_path = core.path

    # --- construction helpers --------------------------------------------------------------------------------------
    @staticmethod
    def _resolve_model(core: Core, name):
        if not isinstance(name, str) or _MODEL_NAME.fullmatch(name) is None:
            raise UnknownModelError(f"unknown model {_show(name)}: a model is '<family>-<version>', for example sim-7b-v1")
        for i, ch in enumerate(name):
            if ch == "-" and 0 < i < len(name) - 1:
                family, version = name[:i], name[i + 1:]
                spec = core.builtin_model(family, version)
                if spec is not None:
                    return family, version, spec
        raise UnknownModelError(f"unknown model {_show(name)}: the device model table has the families sim-1b, sim-3b and "
                                f"sim-7b, written '<family>-<version>', for example sim-7b-v1")

    def _create_device(self, salt, hbm: int, spec) -> None:
        L = self._core.lib
        buf, err = ConfigBuffer(), SacErr()
        cfg = buf.cfg                                          # a view of the first bytes of buf
        try:
            L.sac_dev_config_init(C.byref(cfg))
            cfg.hbm_bytes = hbm
            cfg.vocab = self._v.handle
            cfg.max_loras = 0 if self.lora is None else 1       # no slot without an adapter, one with. The KV limits keep the defaults of
                                                                # sac_dev_config_init: the oracle calls none of the functions of KV transfer
            if salt is None:
                cfg.flags |= SAC_DEV_FLAG_PUBLIC_SALT
            else:
                if not isinstance(salt, (bytes, bytearray)) or len(salt) != 16:
                    raise SaltError("the salt must be 16 bytes (bytes or bytearray)")
                if not any(salt):
                    raise SaltError("the salt must not be all zero")
                src = (C.c_char * 16).from_buffer(salt) if isinstance(salt, bytearray) else salt
                C.memmove(cfg.salt, src, 16)
                del src
            rc = L.sac_dev_create(C.byref(cfg), C.byref(self._dev), C.byref(err))
        finally:
            C.memset(C.addressof(buf), 0, C.sizeof(buf))        # the config held the salt: wipe it, success or not
        if rc != SAC_OK:
            raise_core("sac_dev_create", rc, err)
        spec.struct_size = C.sizeof(spec)
        model, already = C.c_uint32(), C.c_int32()
        rc = L.sac_dev_load_model(self._dev, C.byref(spec), C.byref(model), C.byref(already), C.byref(err))
        if rc != SAC_OK:
            L.sac_dev_destroy(self._dev)
            self._dev = C.c_void_p()
            raise_core("sac_dev_load_model", rc, err)
        self._model = model.value
        if self.lora is not None:
            lspec = LoraSpec()
            lspec.struct_size, lspec.model = LORA_SPEC_STRUCT_SIZE, model.value
            lspec.lora_id, lspec.version = self.lora.encode("ascii"), self.lora_version.encode("ascii")
            lspec.weights_bytes, lspec.load_time_ns = LORA_WEIGHTS_BYTES, LORA_LOAD_TIME_NS
            handle, again = C.c_uint32(), C.c_int32()
            rc = L.sac_dev_load_lora(self._dev, C.byref(lspec), C.byref(handle), C.byref(again), C.byref(err))
            if rc != SAC_OK:
                L.sac_dev_destroy(self._dev)
                self._dev = C.c_void_p()
                raise_core("sac_dev_load_lora", rc, err)
            self._lora = handle.value

    def _info(self) -> DevInfo:
        info = DevInfo()
        self._core.lib.sac_dev_get_info(self._dev, C.byref(info))
        return info

    # --- lifetime ------------------------------------------------------------------------------------------------
    def close(self) -> None:
        """Destroys the device (the library wipes the keys derived from the salt). Idempotent."""
        with self._lock:
            if not self._closed:
                self._closed = True
                if self._dev:
                    self._core.lib.sac_dev_destroy(self._dev)
                    self._dev = C.c_void_p()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    # --- requests ------------------------------------------------------------------------------------------------
    def run(self, *, prompt_tokens=None, messages=None, temperature=0.0, top_p=1.0, seed=0, max_tokens=256, stop=()) -> dict:
        """The output of the card for one request. Exactly one of `prompt_tokens` (token ids) and `messages` (chat messages,
        rendered with the simtok chat template) is given. Numbers are parsed as in simaccel.md section 5: a str is a
        decimal text, an int or float a number; temperature and top_p are converted to binary32 once. Raises the errors of
        errors.py (all are ValueErrors or OracleErrors)."""
        if (prompt_tokens is None) == (messages is None):
            raise BadInputError("give exactly one of prompt_tokens and messages")
        t = params.parse_temperature(temperature)
        p = params.parse_top_p(top_p)
        seed64 = params.parse_seed(seed)
        mt = params.parse_max_tokens(max_tokens)
        stops = check_stops(stop)
        with self._lock:
            self._check_usable()
            prompt = self._prompt_ids(prompt_tokens, messages)
            self._check_context(len(prompt), mt)
            return self._generate(prompt, t, p, seed64, mt, stops)

    def device_tokens(self, *, prompt_tokens, count, temperature=0.0, top_p=1.0, seed=0) -> list:
        """The first `count` tokens the device samples for a prompt, whatever they are: no stop string, and EOS is a token like any
        other that is fed back (a canary of the device does not end at EOS; `run` does). The same procedure, parsing and context
        rule as `run`; used by canary.py."""
        t = params.parse_temperature(temperature)
        p = params.parse_top_p(top_p)
        seed64 = params.parse_seed(seed)
        n = params.parse_integer(count, "count")
        if n < 1:
            raise BadInputError("count must be at least 1")
        with self._lock:
            self._check_usable()
            prompt = self._prompt_ids(prompt_tokens, None)
            self._check_context(len(prompt), n)
            return self._generate(prompt, t, p, seed64, n, [], raw=True)

    def _check_usable(self) -> None:
        if self._closed:
            raise InternalError("this Oracle is closed")
        if self._broken:
            raise InternalError("the device of this Oracle is in an unknown state after an earlier failure; make a new one")

    def encode_chat(self, messages) -> list:
        """The prompt tokens of chat messages (len(...) is prompt_tokens of the card)."""
        return self._chat_ids(messages)

    def _chat_ids(self, messages) -> list:
        if isinstance(messages, (str, bytes, Mapping)) or not hasattr(messages, "__iter__"):
            raise BadInputError("messages must be a list of {role, content} objects")
        msgs, total = [], 0
        for m in messages:
            if not isinstance(m, Mapping) or "role" not in m or "content" not in m:
                raise BadInputError("every message needs a role and a content")
            role, content = m["role"], m["content"]
            if not isinstance(role, str):
                raise BadInputError("a message role must be a string")
            if not isinstance(content, str):
                raise BadInputError("a message content must be a string")
            total += len(content)
            if total > MAX_CHAT_BYTES:
                raise BadInputError("the messages are too long")
            msgs.append({"role": role, "content": content})
        simtok = paths.import_simtok()
        try:
            return self._v.tok.encode_chat(msgs)
        except simtok.RoleError:
            raise BadInputError("a message role must be system, user or assistant") from None

    def _prompt_ids(self, prompt_tokens, messages) -> list:
        if messages is not None:
            ids = self._chat_ids(messages)
        else:
            if isinstance(prompt_tokens, (str, bytes, Mapping)) or not hasattr(prompt_tokens, "__iter__"):
                raise BadInputError("prompt_tokens must be a list of token ids")
            ids = list(prompt_tokens)
            n = self.vocab_size
            for x in ids:
                if type(x) is not int:
                    raise BadInputError("a token id must be an integer")
                if not 0 <= x < n:
                    raise BadInputError(f"token id {x} is outside the vocabulary [0, {n})")
        if not ids:
            raise BadInputError("the prompt is empty")
        return ids

    def _check_context(self, m: int, max_tokens: int) -> None:
        mc = self.max_context
        if m > mc:
            raise ContextError(f"the prompt has {m} tokens, the context of {self.model} is {mc}")
        if m + max_tokens - 1 > mc:
            raise ContextError(f"prompt_tokens + max_tokens - 1 = {m + max_tokens - 1} exceeds the context of {self.model} "
                               f"({mc} tokens): the device cannot write position {mc}")

    # --- the device procedure -------------------------------------------------------------------------------------
    def _generate(self, prompt, temperature: float, top_p: float, seed: int, max_tokens: int, stops, raw: bool = False):
        L = self._core.lib
        dev, bt = self._dev, self.block_tokens
        m = len(prompt)
        nb = -(-(m + max_tokens - 1) // bt)                       # blocks that cover positions 0 .. m + max_tokens - 2
        err = SacErr()
        blocks = (u32 * nb)()
        seqh = (u64 * 1)()
        allocated = opened = False
        try:
            rc = L.sac_dev_alloc_blocks(dev, nb, blocks, C.byref(err))
            if rc != SAC_OK:
                raise_core("sac_dev_alloc_blocks", rc, err)
            allocated = True
            spec = SeqSpec()
            spec.request_tag, spec.model, spec.lora = TAG, self._model, self._lora
            spec.temperature, spec.top_p, spec.seed = temperature, top_p, seed
            rc = L.sac_dev_open_seqs(dev, C.byref(spec), 1, seqh, C.byref(err))
            if rc != SAC_OK:
                raise_core("sac_dev_open_seqs", rc, err)
            opened = True
            result = self._run_sequence(seqh, blocks, nb, prompt, max_tokens, stops, err, raw)
        finally:
            self._cleanup(seqh, blocks, nb, opened, allocated, err)
        if self._broken:
            raise InternalError("the device did not return to the empty state after a request")
        return result

    def _cleanup(self, seqh, blocks, nb, opened, allocated, err) -> None:
        """Closes the sequence and frees its blocks and checks that the device is empty again; if it is not, the device is
        reset, and if that fails the Oracle is dead."""
        L, dev = self._core.lib, self._dev
        ok = True
        if opened:
            closed, unknown = C.c_uint32(), C.c_uint32()
            ok &= L.sac_dev_close_seqs(dev, seqh, 1, C.byref(closed), C.byref(unknown), C.byref(err)) == SAC_OK
        if allocated:
            ok &= L.sac_dev_free_blocks(dev, blocks, nb, 0, C.byref(err)) == SAC_OK
        if ok:
            st = DevStats()
            L.sac_dev_get_stats(dev, C.byref(st))
            ok = st.kv_blocks_allocated == 0 and st.seqs_open == 0
        if not ok and L.sac_dev_reset(dev, C.byref(err)) != SAC_OK:
            self._broken = True

    def _run_sequence(self, seqh, blocks, nb: int, prompt, max_tokens: int, stops, err: SacErr, raw: bool = False):
        L, dev, eos = self._core.lib, self._dev, self.eos
        m = len(prompt)
        prompt_c = (u32 * m)(*prompt)
        a_flags, a_pos, a_nin = (u32 * 1)(), (u32 * 1)(), (u32 * 1)()
        a_keep, a_napp, a_tok, out_tok = (u32 * 1)(), (u32 * 1)(), (u32 * 1)(), (u32 * 1)()
        sin = StepIn()
        sin.struct_size, sin.n = C.sizeof(StepIn), 1
        sin.seq, sin.flags, sin.pos, sin.n_in, sin.keep, sin.n_append = seqh, a_flags, a_pos, a_nin, a_keep, a_napp
        sout = StepOut()
        sout.struct_size = C.sizeof(StepOut)
        sout.token = out_tok
        p_in, p_out, p_err = C.byref(sin), C.byref(sout), C.byref(err)
        step = L.sac_dev_step

        # prefill: chunks of at most self.chunk tokens, NO_SAMPLE on every chunk but the last
        pos = 0
        while pos < m:
            n = min(self.chunk, m - pos)
            a_flags[0] = SAC_STEP_PREFILL | (0 if pos + n == m else SAC_STEP_NO_SAMPLE)
            a_pos[0], a_nin[0] = pos, n
            if pos == 0:
                a_keep[0], a_napp[0] = 0, nb
                sin.append_blocks, sin.n_append_blocks = blocks, nb
            else:
                a_keep[0], a_napp[0] = nb, 0
                sin.append_blocks, sin.n_append_blocks = None, 0
            chunk_c = prompt_c if n == m else (u32 * n).from_buffer(prompt_c, 4 * pos)
            sin.in_tokens, sin.n_in_tokens = chunk_c, n
            rc = step(dev, p_in, p_out, p_err)
            if rc != SAC_OK:
                raise_core("sac_dev_step (prefill)", rc, err)
            del chunk_c
            pos += n

        # decode: token i (from 1) is sampled at position m + i - 2; token 1 came with the last prefill chunk
        a_flags[0], a_nin[0], a_keep[0], a_napp[0] = 0, 1, nb, 0
        sin.in_tokens, sin.n_in_tokens = a_tok, 1
        sin.append_blocks, sin.n_append_blocks = None, 0
        if raw:                                                   # the tokens the device samples, no end rule: see device_tokens
            tokens = [out_tok[0]]
            while len(tokens) < max_tokens:
                a_pos[0], a_tok[0] = m + len(tokens) - 1, tokens[-1]
                rc = step(dev, p_in, p_out, p_err)
                if rc != SAC_OK:
                    raise_core("sac_dev_step (decode)", rc, err)
                tokens.append(out_tok[0])
            return tokens
        tokens, parts = [], []
        with self._v.tok.stream(stops) as stream:
            tok = out_tok[0]
            i = 1
            while True:
                tokens.append(tok)
                if tok == eos:                                    # EOS counts; the stream releases what it held back
                    parts.append(stream.finish())
                    reason = "stop"
                    break
                parts.append(stream.push(tok))
                if stream.stopped:                                # this token completed a stop string
                    reason = "stop"
                    break
                if i == max_tokens:
                    parts.append(stream.finish())
                    reason = "length"
                    break
                i += 1
                a_pos[0], a_tok[0] = m + i - 2, tok
                rc = step(dev, p_in, p_out, p_err)
                if rc != SAC_OK:
                    raise_core("sac_dev_step (decode)", rc, err)
                tok = out_tok[0]
        return {"prompt_tokens": m, "tokens": tokens, "text": "".join(parts), "completion_tokens": len(tokens),
                "finish_reason": reason}


def _show(value) -> str:
    text = repr(value)
    return text if len(text) <= 60 else text[:57] + "..."
