"""Where the oracle finds its parts: the core library, the tokenizer library and module, and the vocabulary file.

Search order, first hit wins (an environment variable that is set must be right, it is not skipped):

  core library     $SIMACCEL_LIB; then build/ and the package root if every CPU has x86-64-v3
                   (AVX2, BMI1/2, FMA, F16C, LZCNT, MOVBE); then build/v2/ and v2/, the same code compiled for x86-64-v2.
                   Within each CPU tier, libsimaccel_core.so is tried in both places before the legacy name libsimaccel.so,
                   so the packaged core takes precedence over the C ABI client library. Both tiers give the same bits;
                   the v3 one is about 3% faster.
  tokenizer lib    $SIMTOK_LIB (the variable of the simtok binding itself); then build/libsimtok.so and libsimtok.so next to
                   the package root; then what the simtok binding finds next to itself. A library that only the system loader
                   would find by its bare name is refused.
  simtok module    $SIMACCEL_SIMTOK_DIR/simtok.py; else simtok/simtok.py next to the package root; else ../simtok/python/simtok.py of
                   the package root (the layout of tasks/F2-inference/simaccel). The file is loaded by its path, under a private module name:
                   a module called simtok that is importable in the environment (PYTHONPATH, the current directory, site-packages)
                   or already imported is never used, so nothing outside the oracle can change what it computes.
  vocabulary       $SIMACCEL_VOCAB; then simtok-v0.merges next to the package root, in build/ there, and
                   ../simtok/vocab/simtok-v0.merges (the layout of tasks/F2-inference/simaccel).

The "package root" is the directory that holds simaccel_oracle/ (tasks/F2-inference/simaccel/oracle in the repository).
"""
from __future__ import annotations

import importlib.util
import os
import sys
import threading

from .errors import InstallationError

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SIMACCEL_DIR = os.path.dirname(ROOT)

ENV_LIB = "SIMACCEL_LIB"
ENV_VOCAB = "SIMACCEL_VOCAB"
ENV_SIMTOK_DIR = "SIMACCEL_SIMTOK_DIR"
ENV_SIMTOK_LIB = "SIMTOK_LIB"

CORE_LIBRARY_NAMES = ("libsimaccel_core.so", "libsimaccel.so")      # the packaged core, then the legacy build name

_V3_FLAGS = ("avx", "avx2", "bmi1", "bmi2", "f16c", "fma", "abm", "movbe", "xsave")
SIMTOK_MODULE_NAME = "_simaccel_oracle_simtok"


def cpu_supports_x86_64_v3(cpuinfo: str = "/proc/cpuinfo") -> bool:
    """True if every processor that `cpuinfo` lists has the features of the x86-64-v3 level (the process may run on any of
    them); False if one lacks a feature, or if the file cannot be read or lists no processor."""
    seen = False
    try:
        with open(cpuinfo, "r", encoding="ascii", errors="replace") as f:
            for line in f:
                if line.startswith("flags"):
                    seen = True
                    flags = set(line.split(":", 1)[1].split())
                    if not all(x in flags for x in _V3_FLAGS):
                        return False
    except OSError:
        return False
    return seen


def _first_file(candidates, what: str, hint: str) -> str:
    for c in candidates:
        if os.path.isfile(c):
            return c
    raise InstallationError(f"{what} not found (looked at: {', '.join(candidates)}); {hint}")


def find_core_library() -> str:
    env = os.environ.get(ENV_LIB)
    if env:
        if not os.path.isfile(env):
            raise InstallationError(f"${ENV_LIB} is set to {env!r}, which is not a file")
        return env
    v3 = [os.path.join(d, n) for n in CORE_LIBRARY_NAMES for d in (os.path.join(ROOT, "build"), ROOT)]
    v2 = [os.path.join(d, n) for n in CORE_LIBRARY_NAMES for d in (os.path.join(ROOT, "build", "v2"), os.path.join(ROOT, "v2"))]
    candidates = (v3 if cpu_supports_x86_64_v3() else []) + v2
    return _first_file(candidates, "the core library libsimaccel_core.so (or legacy libsimaccel.so)", "run `make` in the oracle directory")


def find_vocab() -> str:
    env = os.environ.get(ENV_VOCAB)
    if env:
        if not os.path.isfile(env):
            raise InstallationError(f"${ENV_VOCAB} is set to {env!r}, which is not a file")
        return env
    candidates = [os.path.join(ROOT, "simtok-v0.merges"), os.path.join(ROOT, "build", "simtok-v0.merges"),
                  os.path.join(SIMACCEL_DIR, "simtok", "vocab", "simtok-v0.merges")]
    return _first_file(candidates, "the vocabulary simtok-v0.merges", f"set ${ENV_VOCAB}")


def find_simtok_file() -> str:
    """The simtok.py that the oracle loads (see the search order above)."""
    env = os.environ.get(ENV_SIMTOK_DIR)
    if env:
        path = os.path.join(env, "simtok.py")
        if not os.path.isfile(path):
            raise InstallationError(f"${ENV_SIMTOK_DIR} is set to {env!r}, which holds no simtok.py")
        return path
    candidates = [os.path.join(ROOT, "simtok", "simtok.py"), os.path.join(SIMACCEL_DIR, "simtok", "python", "simtok.py")]
    return _first_file(candidates, "the tokenizer module simtok.py", f"set ${ENV_SIMTOK_DIR}")


_simtok = None
_simtok_lock = threading.Lock()


def import_simtok():
    """The simtok Python binding, loaded from the file found by find_simtok_file with the library found as above. One module
    per process, under the private name SIMTOK_MODULE_NAME; `sys.modules['simtok']`, if there is one, is neither read nor changed."""
    global _simtok
    with _simtok_lock:
        if _simtok is not None:
            return _simtok
        path = find_simtok_file()
        if not os.environ.get(ENV_SIMTOK_LIB):
            for c in (os.path.join(ROOT, "build", "libsimtok.so"), os.path.join(ROOT, "libsimtok.so")):
                if os.path.isfile(c):
                    os.environ[ENV_SIMTOK_LIB] = c
                    break
        spec = importlib.util.spec_from_file_location(SIMTOK_MODULE_NAME, path)
        if spec is None or spec.loader is None:
            raise InstallationError(f"{path!r} cannot be loaded as a Python module")
        module = importlib.util.module_from_spec(spec)
        sys.modules[SIMTOK_MODULE_NAME] = module
        try:
            spec.loader.exec_module(module)
        except Exception as e:                           # ImportError for a missing library, AttributeError for a wrong one, ...
            sys.modules.pop(SIMTOK_MODULE_NAME, None)
            raise InstallationError(f"the simtok module {path!r} or its library cannot be loaded: {type(e).__name__}: {e}") from None
        lib_name = getattr(getattr(module, "_lib", None), "_name", "")
        if isinstance(lib_name, str) and lib_name and "/" not in lib_name:      # a bare name: the system loader's search path
            sys.modules.pop(SIMTOK_MODULE_NAME, None)
            raise InstallationError(f"the simtok library was found by the system loader ({lib_name!r}); "
                                    f"give its path in ${ENV_SIMTOK_LIB} or put it in build/ next to the package")
        requested = os.environ.get(ENV_SIMTOK_LIB)
        if requested and isinstance(lib_name, str) and lib_name and lib_name != requested:     # the binding fell back to another library: a variable that is set must be right
            sys.modules.pop(SIMTOK_MODULE_NAME, None)
            raise InstallationError(f"${ENV_SIMTOK_LIB} is set to {requested!r}, but the simtok binding loaded {lib_name!r} instead "
                                    f"(the file is not a usable tokenizer library)")
        _simtok = module
        return module
