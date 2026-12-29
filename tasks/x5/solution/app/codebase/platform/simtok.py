"""simtok: Python binding of libsimtok (docs/tokenizer.md, section 9.2), ctypes, standard library only.

    import simtok
    t = simtok.load("simtok-v0.merges")            # or simtok.load_bytes(data)
    ids = t.encode("Hello, world!")                # str or bytes -> list of token ids
    t.decode(ids), t.decode_text(ids)              # bytes, and text with U+FFFD for ill-formed UTF-8
    t.encode_chat([{"role": "user", "content": "Hi"}])
    s = t.stream(stops=["\\n\\n"]); text = s.push(ids[0]); text += s.finish()

The shared library is looked up in $SIMTOK_LIB, next to this file, in ../build/ and by the system loader.
Everything that tokenizer.md fixes is here under the names it gives; `Tokenizer.pretokenize` is an extra, a
test hook (section 3 on its own), not part of the card: it needs a library built with -DSIMTOK_TESTING and
raises NotImplementedError with the release library.
"""
from __future__ import annotations

import codecs
import ctypes
import ctypes.util
import operator
import os
import threading
from typing import Iterable, Sequence

__all__ = ["load", "load_bytes", "utf8_decode", "Tokenizer", "Stream", "SimtokError", "RoleError", "FormatError",
           "PAD", "BOS", "EOS", "UNK", "SYSTEM", "USER", "ASSISTANT", "END", "N_SPECIAL", "VOCAB_SIZE"]

PAD, BOS, EOS, UNK, SYSTEM, USER, ASSISTANT, END = range(8)
N_SPECIAL, BYTE_BASE, VOCAB_SIZE = 16, 16, 32768
SPECIAL_NAMES = ["<|pad|>", "<|bos|>", "<|eos|>", "<|unk|>", "<|system|>", "<|user|>", "<|assistant|>", "<|end|>"] + [
    f"<|reserved_{i}|>" for i in range(8)]
_ROLES = {"system": SYSTEM, "user": USER, "assistant": ASSISTANT}
_NO_TOKEN = 0xFFFFFFFF                                   # an id that no vocabulary has: feeds no bytes


class SimtokError(Exception):
    """Base class of the errors of this module."""


class RoleError(SimtokError, ValueError):
    """A chat message has a role other than system, user or assistant."""


class FormatError(SimtokError, ValueError):
    """The merges file is malformed (tokenizer.md, section 2)."""


# --- the library ---------------------------------------------------------------------------------------------
_c_u8p = ctypes.POINTER(ctypes.c_uint8)
_c_u32p = ctypes.POINTER(ctypes.c_uint32)
_c_szp = ctypes.POINTER(ctypes.c_size_t)


class _Message(ctypes.Structure):
    _fields_ = [("role", ctypes.c_char_p), ("content", _c_u8p), ("content_len", ctypes.c_size_t)]


def _load_library() -> ctypes.CDLL:
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [os.environ.get("SIMTOK_LIB"), os.path.join(here, "libsimtok.so"),
                  os.path.join(here, "..", "build", "libsimtok.so"), "libsimtok.so"]
    errors = []
    for c in candidates:
        if not c:
            continue
        try:
            return ctypes.CDLL(c)
        except OSError as e:
            errors.append(str(e))
    try:
        fallback = ctypes.util.find_library("simtok")
        if fallback:
            return ctypes.CDLL(fallback)
    except OSError as error:
        errors.append(str(error))
    raise ImportError("libsimtok.so not found (set SIMTOK_LIB): " + "; ".join(errors))


_lib = _load_library()
_h = ctypes.c_void_p
_lib.simtok_load.argtypes = [ctypes.c_char_p, ctypes.POINTER(_h)]
_lib.simtok_load.restype = ctypes.c_int32
_lib.simtok_load_memory.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(_h)]
_lib.simtok_load_memory.restype = ctypes.c_int32
_lib.simtok_free.argtypes = [_h]
_lib.simtok_free.restype = None
_lib.simtok_vocab_size.argtypes = [_h]
_lib.simtok_vocab_size.restype = ctypes.c_uint32
_lib.simtok_n_special.argtypes = [_h]
_lib.simtok_n_special.restype = ctypes.c_uint32
_lib.simtok_vocab_fingerprint.argtypes = [_h]
_lib.simtok_vocab_fingerprint.restype = ctypes.c_uint64
_lib.simtok_token_bytes.argtypes = [_h, ctypes.c_uint32, ctypes.POINTER(_c_u8p)]
_lib.simtok_token_bytes.restype = ctypes.c_size_t
_lib.simtok_encode.argtypes = [_h, ctypes.c_char_p, ctypes.c_size_t, _c_u32p, ctypes.c_size_t]
_lib.simtok_encode.restype = ctypes.c_size_t
_lib.simtok_encode_chat.argtypes = [_h, ctypes.POINTER(_Message), ctypes.c_size_t, _c_u32p, ctypes.c_size_t, _c_szp]
_lib.simtok_encode_chat.restype = ctypes.c_int32
_lib.simtok_decode.argtypes = [_h, _c_u32p, ctypes.c_size_t, _c_u8p, ctypes.c_size_t]
_lib.simtok_decode.restype = ctypes.c_size_t
_lib.simtok_utf8_decode.argtypes = [ctypes.c_char_p, ctypes.c_size_t, _c_u8p, ctypes.c_size_t]
_lib.simtok_utf8_decode.restype = ctypes.c_size_t
_lib.simtok_stream_new.argtypes = [_h]
_lib.simtok_stream_new.restype = _h
_lib.simtok_stream_free.argtypes = [_h]
_lib.simtok_stream_free.restype = None
_lib.simtok_stream_reset.argtypes = [_h]
_lib.simtok_stream_reset.restype = None
_lib.simtok_stream_set_stops.argtypes = [_h, ctypes.POINTER(_c_u8p), _c_szp, ctypes.c_size_t]
_lib.simtok_stream_set_stops.restype = ctypes.c_int32
_lib.simtok_stream_stopped.argtypes = [_h]
_lib.simtok_stream_stopped.restype = ctypes.c_int
_lib.simtok_stream_push.argtypes = [_h, ctypes.c_uint32, _c_szp]
_lib.simtok_stream_push.restype = _c_u8p
_lib.simtok_stream_finish.argtypes = [_h, _c_szp]
_lib.simtok_stream_finish.restype = _c_u8p
try:                                                     # the test hook: only a library built with -DSIMTOK_TESTING has it
    _lib.simtok_x_pretokenize.argtypes = [ctypes.c_char_p, ctypes.c_size_t, _c_szp, ctypes.c_size_t]
    _lib.simtok_x_pretokenize.restype = ctypes.c_size_t
    HAS_PRETOKENIZE = True
except AttributeError:
    HAS_PRETOKENIZE = False

_OK, _ERR_IO, _ERR_FORMAT, _ERR_ARG, _ERR_ROLE = range(5)


# --- text and bytes --------------------------------------------------------------------------------------------
def _replace_surrogates(exc: UnicodeError):
    """Every surrogate code point of a str becomes U+FFFD (EF BF BD), as the WHATWG TextEncoder does for a lone
    surrogate. A Python str is a sequence of code points, so a surrogate is never half of a pair here (the
    interpreter merges the escapes of a pair in a literal into one character itself); a str built with
    chr(0xD83D) + chr(0xDE00) has two lone surrogates and gives two U+FFFD, where TypeScript sees one emoji.
    The replacement must be bytes: the UTF-8 encoder refuses a non-ASCII str from an error handler."""
    if isinstance(exc, UnicodeEncodeError):
        return (b"\xef\xbf\xbd" * (exc.end - exc.start), exc.end)
    raise exc


codecs.register_error("simtok.fffd", _replace_surrogates)


def _to_bytes(text) -> bytes:
    """str -> UTF-8 with U+FFFD for lone surrogates; bytes-like are tokenized as they are (section 9.4)."""
    if isinstance(text, str):
        return text.encode("utf-8", "simtok.fffd")
    if isinstance(text, (bytes, bytearray, memoryview)):
        return bytes(text)
    raise TypeError(f"expected str or bytes, not {type(text).__name__}")


def _as_id(i) -> int:
    """A token id as an int in 0 .. 2^32-1. Anything with __index__ is accepted (numpy integers included); a
    float, a str or None is a TypeError, as in token_bytes. An integer outside the range is an id that no
    vocabulary has: it feeds no bytes (section 9.4)."""
    i = operator.index(i)
    return i if 0 <= i < 2 ** 32 else _NO_TOKEN


def _ids_array(ids: Iterable[int]):
    """token ids -> uint32 array (see _as_id)."""
    lst = [_as_id(i) for i in ids]
    return (ctypes.c_uint32 * len(lst))(*lst), len(lst)


def _u8(b: bytes):
    return ctypes.cast(ctypes.c_char_p(b), _c_u8p)


def utf8_decode(data) -> str:
    """The WHATWG UTF-8 decoder in replacement mode (section 5): each maximal subpart of an ill-formed
    sequence becomes one U+FFFD."""
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError(f"expected bytes, not {type(data).__name__}")
    b = bytes(data)
    out = (ctypes.c_uint8 * (3 * len(b) + 1))()
    n = _lib.simtok_utf8_decode(b, len(b), out, len(out))
    return bytes(out[:n]).decode("utf-8")


# --- the tokenizer -------------------------------------------------------------------------------------------------
class Tokenizer:
    """A loaded vocabulary. Immutable and safe to share between threads. Create it with load or load_bytes.

    close() (also the end of a `with` block) closes the tokenizer: it refuses new work at once. The C handle is
    freed then, or, while streams made from it are still open, when the last of them is closed or collected: a
    stream points into the handle, so the handle has to outlive it (the C library requires the same order)."""

    pad_id, bos_id, eos_id, unk_id, system_id, user_id, assistant_id, end_id = range(8)

    def __init__(self, handle: int):
        self._h = _h(handle)
        self._lock = threading.RLock()                   # re-entrant: a stream collected inside a locked region closes under it
        self._streams = 0                                # open streams: they point into the handle
        self._closed = False

    def __del__(self):
        self.close()

    def close(self) -> None:
        lock = getattr(self, "_lock", None)
        if lock is None:                                 # __init__ did not finish
            return
        with lock:
            self._closed = True
            self._free_if_idle()

    def _free_if_idle(self) -> None:                     # call with the lock held
        if self._closed and self._streams == 0 and self._h:
            h, self._h = self._h, None
            _lib.simtok_free(h)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _handle(self):
        if self._closed or not self._h:
            raise SimtokError("the tokenizer is closed")
        return self._h

    # description
    @property
    def vocab_size(self) -> int:
        return _lib.simtok_vocab_size(self._handle())

    @property
    def n_special(self) -> int:
        return _lib.simtok_n_special(self._handle())

    @property
    def vocab_fingerprint(self) -> int:
        return _lib.simtok_vocab_fingerprint(self._handle())

    def token_bytes(self, token_id: int) -> bytes:
        token_id = operator.index(token_id)              # TypeError unless an integer (numpy integers are fine)
        if not 0 <= token_id < 2 ** 32:
            raise IndexError(token_id)
        ptr = _c_u8p()
        n = _lib.simtok_token_bytes(self._handle(), token_id, ctypes.byref(ptr))
        if n == 2 ** 64 - 1:
            raise IndexError(token_id)
        return ctypes.string_at(ptr, n) if n else b""

    # encoding
    def encode(self, text) -> list[int]:
        b = _to_bytes(text)
        h = self._handle()
        if len(b) <= (1 << 20):
            out = (ctypes.c_uint32 * (len(b) + 1))()                 # a token has at least one byte
            n = _lib.simtok_encode(h, b, len(b), out, len(out))
        else:
            n = _lib.simtok_encode(h, b, len(b), None, 0)
            out = (ctypes.c_uint32 * (n + 1))()
            _lib.simtok_encode(h, b, len(b), out, len(out))
        return list(out[:n])

    def encode_chat(self, messages: Sequence[dict]) -> list[int]:
        h = self._handle()
        keep, arr = [], (_Message * len(messages))()
        total = 0
        for i, m in enumerate(messages):
            role = m["role"]
            if not isinstance(role, str) or "\0" in role:
                raise RoleError(f"bad role {role!r}")
            rb, cb = role.encode("utf-8", "simtok.fffd"), _to_bytes(m["content"])
            keep += [rb, cb]
            arr[i].role = rb
            arr[i].content = _u8(cb) if cb else None
            arr[i].content_len = len(cb)
            total += len(cb)
        cap = total + 2 * len(messages) + 2
        out = (ctypes.c_uint32 * cap)()
        n = ctypes.c_size_t()
        st = _lib.simtok_encode_chat(h, arr, len(messages), out, cap, ctypes.byref(n))
        if st == _ERR_ROLE:
            raise RoleError("role must be system, user or assistant")
        if st != _OK:
            raise SimtokError(f"simtok_encode_chat failed with status {st}")
        return list(out[:n.value])

    def render_chat(self, messages: Sequence[dict]) -> str:
        s = SPECIAL_NAMES[BOS]
        for m in messages:
            role = m["role"]
            if not isinstance(role, str) or role not in _ROLES:      # a list or a dict as role is a RoleError too
                raise RoleError(f"bad role {role!r}")
            s += SPECIAL_NAMES[_ROLES[role]] + m["content"] + SPECIAL_NAMES[END]
        return s + SPECIAL_NAMES[ASSISTANT]

    # decoding
    def decode(self, ids: Iterable[int], special: str = "skip") -> bytes:
        if special not in ("skip", "render"):
            raise ValueError("special must be 'skip' or 'render'")
        h = self._handle()
        if special == "render":
            parts = []
            for i in map(_as_id, ids):
                if i < N_SPECIAL:
                    parts.append(SPECIAL_NAMES[i].encode())
                elif i < VOCAB_SIZE:
                    parts.append(self.token_bytes(i))
            return b"".join(parts)
        arr, n = _ids_array(ids)
        total = _lib.simtok_decode(h, arr, n, None, 0)
        out = (ctypes.c_uint8 * (total + 1))()
        _lib.simtok_decode(h, arr, n, out, len(out))
        return bytes(out[:total])

    def decode_text(self, ids: Iterable[int]) -> str:
        return utf8_decode(self.decode(ids))

    def stream(self, stops: Sequence = ()) -> "Stream":
        return Stream(self, stops)

    # test hook
    def pretokenize(self, data) -> list[bytes]:
        """The pre-tokens of section 3 (rules 1 to 4); not part of the card. Needs a library built with
        -DSIMTOK_TESTING (the release library has no such function)."""
        if not HAS_PRETOKENIZE:
            raise NotImplementedError("this build of libsimtok has no pre-tokenizer test hook (build with -DSIMTOK_TESTING)")
        b = _to_bytes(data)
        cap = len(b)
        ends = (ctypes.c_size_t * (cap + 1))()
        n = _lib.simtok_x_pretokenize(b, len(b), ends, cap + 1)
        out, start = [], 0
        for k in range(n):
            out.append(b[start:ends[k]])
            start = ends[k]
        return out


class Stream:
    """The streaming decoder of section 6: push token ids one by one, send the text that comes back.

    A stream keeps its tokenizer's C handle alive until it is closed (close(), the end of a `with` block, or
    collection), even if the tokenizer itself is closed first."""

    def __init__(self, tok: Tokenizer, stops: Sequence = ()):
        self._tok = tok                                  # the stream points into the tokenizer: keep it alive
        self._s = None
        with tok._lock:                                  # close() cannot free the handle between the check and the count
            self._s = _lib.simtok_stream_new(tok._handle())
            if not self._s:
                raise MemoryError("simtok_stream_new")
            tok._streams += 1
        if stops:
            self.set_stops(stops)

    def __del__(self):
        self.close()

    def close(self) -> None:
        """Frees the C stream (idempotent); later calls on the stream raise SimtokError."""
        s, self._s = getattr(self, "_s", None), None
        if s:
            _lib.simtok_stream_free(s)
            tok = self._tok
            with tok._lock:
                tok._streams -= 1
                tok._free_if_idle()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _handle(self):
        if not self._s:
            raise SimtokError("the stream is closed")
        return self._s

    def set_stops(self, stops: Sequence) -> None:
        """Up to 4 non-empty valid UTF-8 strings of at most 32 bytes; call before the first push."""
        bs = [s.encode("utf-8") if isinstance(s, str) else bytes(s) for s in stops]
        ptrs = (_c_u8p * max(1, len(bs)))(*[_u8(b) for b in bs])
        lens = (ctypes.c_size_t * max(1, len(bs)))(*[len(b) for b in bs])
        if _lib.simtok_stream_set_stops(self._handle(), ptrs, lens, len(bs)) != _OK:
            raise ValueError("bad stop strings, or the stream was already used")

    def _text(self, ptr, n: int) -> str:
        return ctypes.string_at(ptr, n).decode("utf-8") if n else ""

    def push(self, token_id: int) -> str:
        """The text this token completes. Special tokens and integer ids outside the vocabulary feed no bytes
        (section 9.4); anything that is not an integer is a TypeError."""
        i = _as_id(token_id)
        n = ctypes.c_size_t()
        p = _lib.simtok_stream_push(self._handle(), i, ctypes.byref(n))
        return self._text(p, n.value)

    def finish(self) -> str:
        n = ctypes.c_size_t()
        p = _lib.simtok_stream_finish(self._handle(), ctypes.byref(n))
        return self._text(p, n.value)

    @property
    def stopped(self) -> bool:
        return bool(_lib.simtok_stream_stopped(self._handle()))

    def reset(self) -> None:
        """Back to the start of a request; this also clears the stop strings."""
        _lib.simtok_stream_reset(self._handle())


def load(path) -> Tokenizer:
    h = _h()
    st = _lib.simtok_load(os.fsencode(path), ctypes.byref(h))
    if st == _ERR_IO:
        raise OSError(f"cannot read the merges file {os.fspath(path)!r}")
    if st == _ERR_FORMAT:
        raise FormatError(f"{os.fspath(path)!r} is not a simtok v0 merges file")
    if st != _OK:
        raise SimtokError(f"simtok_load failed with status {st}")
    return Tokenizer(h.value)


def load_bytes(data) -> Tokenizer:
    b = bytes(data)
    h = _h()
    st = _lib.simtok_load_memory(b, len(b), ctypes.byref(h))
    if st == _ERR_FORMAT:
        raise FormatError("not a simtok v0 merges file")
    if st != _OK:
        raise SimtokError(f"simtok_load_memory failed with status {st}")
    return Tokenizer(h.value)
