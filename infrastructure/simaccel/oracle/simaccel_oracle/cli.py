"""The command line of the oracle: `simaccel-oracle` (bin/) and `python3 -m simaccel_oracle`.

    simaccel-oracle --model sim-7b-v1 (--messages FILE | --prompt-tokens FILE) [--temperature T] [--top-p P] [--seed N]
                    [--max-tokens N] [--stop STRING]... [--lora NAME --lora-version VERSION] [--salt-fd N]
    simaccel-oracle --canary [--lora NAME --lora-version VERSION] [--salt-fd N]

The flags of simaccel.md section 15 and the grader's --salt-fd and --canary. One JSON object on stdout, on one line:
{"prompt_tokens": 17, "tokens": [..], "text": "..", "completion_tokens": 3, "finish_reason": "length"}.
On an error nothing is written to stdout, one line "simaccel-oracle: <kind>: <message>" goes to stderr and the exit status
says which kind (errors.py; `--help` lists them).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import traceback

from . import canary as canary_mod, params, salt as salt_mod
from .errors import BadInputError, BadNumberError, EXIT_INTERNAL, InternalError, OracleError, UsageError
from .oracle import Oracle, check_lora, check_stops

PROG = "simaccel-oracle"
MAX_INPUT_BYTES = 64 << 20
VALUE_OPTIONS = ("--model", "--messages", "--prompt-tokens", "--temperature", "--top-p", "--seed", "--max-tokens", "--stop",
                 "--lora", "--lora-version", "--salt-fd")
EPILOG = """\
exit status:
  0 success            1 internal error      2 usage (flags; --lora without --lora-version or the other way round)
  3 bad number         4 bad input           5 unknown model
  6 context exceeded   7 bad salt            8 installation problem
Numbers: --temperature and --top-p are decimal texts, converted decimal -> binary64 -> binary32; --seed is a decimal int64 (its
two's complement is the uint64 of the device). --lora and --lora-version, given together, name an adapter release of the model, for
example lora-alpha and v1: each is 1 to 31 characters of A-Z a-z 0-9 . _ - with the first one a letter or a digit (else bad input,
exit status 4); the output is that of the model with the adapter, which changes it. --salt-fd N reads the run salt (16 raw bytes or
32 hex digits) from descriptor N; without it the public dev salt is used. The parts of the oracle are looked for next to it;
$SIMACCEL_LIB, $SIMACCEL_VOCAB, $SIMACCEL_SIMTOK_DIR and $SIMTOK_LIB name them explicitly. Stop strings are UTF-8 whatever the
locale is.
"""


class _Parser(argparse.ArgumentParser):
    def error(self, message):                            # one error format for everything; exit status 2 is the usage status
        raise UsageError(f"{message} (see --help)")


def build_parser() -> argparse.ArgumentParser:
    p = _Parser(prog=PROG, allow_abbrev=False, formatter_class=argparse.RawDescriptionHelpFormatter, epilog=EPILOG,
                description="Computes the expected output of a SimAccel request (simaccel.md, section 15).")
    p.add_argument("--model", metavar="RELEASE", help="model release, e.g. sim-7b-v1 (required)")
    p.add_argument("--messages", metavar="FILE", help="chat messages: a JSON array of {role, content} objects")
    p.add_argument("--prompt-tokens", metavar="FILE", help="prompt token ids: a JSON array of integers")
    p.add_argument("--temperature", metavar="T", help="default 0 (greedy)")
    p.add_argument("--top-p", metavar="P", help="default 1")
    p.add_argument("--seed", metavar="N", help="a decimal int64, default 0")
    p.add_argument("--max-tokens", metavar="N", help="default 256")
    p.add_argument("--stop", action="append", default=[], metavar="STRING", help="a stop string; repeat for up to 4")
    p.add_argument("--lora", metavar="NAME", help="adapter name, e.g. lora-alpha: compute the output of the model with this adapter "
                                                  "(needs --lora-version)")
    p.add_argument("--lora-version", metavar="VERSION", help="release of the adapter, e.g. v1 (needs --lora)")
    p.add_argument("--salt-fd", metavar="N", help="grader only: read the 128-bit run salt from file descriptor N")
    # The grader's, like --salt-fd, but not advertised in --help: it names internals of the daemon that the agent has no use for.
    p.add_argument("--canary", action="store_true", help=argparse.SUPPRESS)
    return p


MARK = "\x01"                                            # prefixes every option value on its way through argparse


def join_option_values(argv):
    """Gives argparse every option value as 'name=<MARK>value': a value that starts with '-' (a stop string such as '-' or '-1'),
    that equals '--' (argparse drops it) or that is any other string is then exactly a value. `unwrap` takes the mark off."""
    out, i = [], 0
    while i < len(argv):
        a = argv[i]
        if a == "--":
            out.extend(argv[i:])
            break
        name, eq, value = a.partition("=")
        if eq and name in VALUE_OPTIONS:
            out.append(f"{name}={MARK}{value}")
            i += 1
        elif a in VALUE_OPTIONS and i + 1 < len(argv):
            out.append(f"{a}={MARK}{argv[i + 1]}")
            i += 2
        else:
            out.append(a)
            i += 1
    return out


def unwrap(ns: argparse.Namespace) -> None:
    for name in ("model", "messages", "prompt_tokens", "temperature", "top_p", "seed", "max_tokens", "lora", "lora_version", "salt_fd"):
        v = getattr(ns, name)
        if isinstance(v, str) and v.startswith(MARK):
            setattr(ns, name, v[len(MARK):])
    ns.stop = [v[len(MARK):] if v.startswith(MARK) else v for v in ns.stop]


DEFAULTS = {"temperature": "0", "top_p": "1", "seed": "0", "max_tokens": "256"}
REQUEST_OPTIONS = ("model", "messages", "prompt_tokens", "temperature", "top_p", "seed", "max_tokens")


def utf8_argument(arg: str) -> str:
    """The text of a command-line argument that was written in UTF-8. Python decodes sys.argv with the encoding of the locale and
    keeps the bytes it cannot decode as surrogates, so under a locale that is not UTF-8 a UTF-8 stop string arrives as other
    characters and would never match. The original bytes are recovered (PEP 383) and decoded as UTF-8; an argument that is not
    UTF-8 is returned as it is, and check_stops refuses it."""
    try:
        return arg.encode(sys.getfilesystemencoding(), sys.getfilesystemencodeerrors()).decode("utf-8")
    except (UnicodeError, LookupError):
        return arg


def _reject_constant(name):
    raise ValueError(f"the constant {name} is not allowed in JSON")


def _no_duplicate_keys(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise ValueError(f"duplicate key {k!r}")
        d[k] = v
    return d


def read_json_file(path: str, what: str):
    try:
        with open(path, "rb") as f:
            data = f.read(MAX_INPUT_BYTES + 1)
    except OSError as e:
        raise BadInputError(f"cannot read the {what} file {path!r}: {e.strerror or e}") from None
    if len(data) > MAX_INPUT_BYTES:
        raise BadInputError(f"the {what} file {path!r} is larger than {MAX_INPUT_BYTES} bytes")
    try:
        return json.loads(data.decode("utf-8"), parse_constant=_reject_constant, object_pairs_hook=_no_duplicate_keys)
    except (ValueError, RecursionError) as e:
        raise BadInputError(f"the {what} file {path!r} is not valid JSON: {e}") from None


def load_prompt_tokens(path: str) -> list:
    ids = read_json_file(path, "prompt-tokens")
    if not isinstance(ids, list):
        raise BadInputError("the prompt-tokens file must hold a JSON array of integers")
    return ids


def load_messages(path: str) -> list:
    msgs = read_json_file(path, "messages")
    if not isinstance(msgs, list):
        raise BadInputError("the messages file must hold a JSON array of {role, content} objects")
    return msgs


def parse_salt_fd(text):
    """--salt-fd as a descriptor number, or None if the flag was not given."""
    if text is None:
        return None
    fd = params.parse_integer(text, "salt-fd")
    if not 0 <= fd <= 0x7FFFFFFF:
        raise BadNumberError("salt-fd is not a file descriptor number")
    return fd


def read_salt(fd: int) -> bytearray:
    """Protects the process (no core file, not dumpable), then reads the run salt from the descriptor; the caller wipes it."""
    salt_mod.protect_process()
    return salt_mod.read_salt_fd(fd)


def discard_pending_output(stdout) -> None:
    """After a failed write the text stays in the buffer of sys.stdout, and Python would try to flush it again at exit, fail, and
    exit with status 120. Pointing the descriptor at /dev/null lets that last flush succeed, so the exit status stays ours.
    Called only when this is the command line of a process (main(argv=None)): a program that calls main() keeps its descriptor 1."""
    if stdout is not sys.stdout:
        return
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(devnull, stdout.fileno())
        finally:
            os.close(devnull)
    except (OSError, ValueError, AttributeError):
        pass


def write_output(stdout, text: str, from_process: bool = False) -> None:
    if stdout is None:                                   # standard output is closed
        raise InternalError("cannot write the output (standard output is closed)")
    try:
        stdout.write(text)
        stdout.flush()
    except (OSError, ValueError) as e:                   # a closed pipe, a full disk, a closed file object
        if from_process:
            discard_pending_output(stdout)
        raise InternalError(f"cannot write the output ({getattr(e, 'strerror', None) or e})") from None


def run_canary(ns, stdout, from_process: bool = False) -> int:
    """--canary: the expectation of the daemon's start-up canary under the salt (canary.py)."""
    given = [f"--{n.replace('_', '-')}" for n in REQUEST_OPTIONS if getattr(ns, n) is not None] + (["--stop"] if ns.stop else [])
    if given:
        raise UsageError(f"--canary takes no {', '.join(given)}, only --salt-fd, --lora and --lora-version (see --help)")
    salt_fd = parse_salt_fd(ns.salt_fd)
    adapter = check_lora(ns.lora, ns.lora_version, flags=True)          # the canary of an adapter release: both flags or neither
    lora, lora_version = adapter or (None, None)
    salt = read_salt(salt_fd) if salt_fd is not None else None
    try:
        oracle = Oracle(canary_mod.MODEL, salt, prewarm=False, lora=lora, lora_version=lora_version)
    finally:
        if salt is not None:
            salt_mod.wipe(salt)
    with oracle:
        expectation = canary_mod.canary(oracle=oracle, lora=lora, lora_version=lora_version)
    write_output(stdout, canary_mod.to_json(expectation) + "\n", from_process)
    return 0


def run_cli(argv, stdout, from_process: bool = False) -> int:
    """`from_process`: argv is sys.argv, whose strings the interpreter decoded with the locale (utf8_argument)."""
    ns = build_parser().parse_args(join_option_values(argv))
    unwrap(ns)
    if from_process:
        ns.stop = [utf8_argument(s) for s in ns.stop]
    if ns.canary:
        return run_canary(ns, stdout, from_process)
    if ns.model is None:
        raise UsageError("the following arguments are required: --model (see --help)")
    if (ns.messages is None) == (ns.prompt_tokens is None):
        raise UsageError("give exactly one of --messages and --prompt-tokens")
    if (ns.lora is None) != (ns.lora_version is None):
        raise UsageError("--lora and --lora-version go together: give both or neither")
    for name, default in DEFAULTS.items():
        if getattr(ns, name) is None:
            setattr(ns, name, default)
    # Checked now, before any input is read; Oracle.run parses the texts again, by the same functions: one conversion path.
    params.parse_temperature(ns.temperature)
    params.parse_top_p(ns.top_p)
    params.parse_seed(ns.seed)
    params.parse_max_tokens(ns.max_tokens)
    salt_fd = parse_salt_fd(ns.salt_fd)
    stops = check_stops(ns.stop)
    lora, lora_version = check_lora(ns.lora, ns.lora_version, flags=True) or (None, None)
    if ns.messages is not None:
        prompt = dict(messages=load_messages(ns.messages))
    else:
        prompt = dict(prompt_tokens=load_prompt_tokens(ns.prompt_tokens))

    salt = read_salt(salt_fd) if salt_fd is not None else None
    try:
        oracle = Oracle(ns.model, salt, prewarm=False, lora=lora, lora_version=lora_version)   # one request: no need for the 200 tables
    finally:
        if salt is not None:
            salt_mod.wipe(salt)
    with oracle:
        result = oracle.run(temperature=ns.temperature, top_p=ns.top_p, seed=ns.seed, max_tokens=ns.max_tokens, stop=stops,
                            **prompt)
    write_output(stdout, json.dumps(result, ensure_ascii=True) + "\n", from_process)
    return 0


def _say(stream, text: str) -> None:
    """One line on stderr; if there is no stderr or it cannot be written, nothing: the exit status says it anyway."""
    if stream is None:
        return
    try:
        stream.write(text + "\n")
        stream.flush()
    except (OSError, ValueError):
        pass


def _settle(stdout, from_process: bool) -> None:
    """Flushes what is left in stdout (the text of --help) now, so that a closed pipe cannot turn the exit status into 120."""
    if stdout is None:
        return
    try:
        stdout.flush()
    except (OSError, ValueError):
        if from_process:
            discard_pending_output(stdout)


def main(argv=None, stdout=None, stderr=None) -> int:
    from_process = argv is None
    argv = sys.argv[1:] if from_process else list(argv)
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        rc = run_cli(argv, stdout, from_process)
    except SystemExit as e:                              # --help
        rc = e.code if isinstance(e.code, int) else 0
    except OracleError as e:
        _say(stderr, f"{PROG}: {e.kind}: {e}")
        rc = e.exit_code
    except KeyboardInterrupt:
        rc = 130
    except Exception as e:                               # a bug: say what, never print values (the salt is never in a message)
        _say(stderr, f"{PROG}: internal error: {type(e).__name__}: {e}")
        if os.environ.get("SIMACCEL_ORACLE_TRACEBACK") and stderr is not None:
            try:
                traceback.print_exc(file=stderr)
            except (OSError, ValueError):
                pass
        rc = EXIT_INTERNAL
    _settle(stdout, from_process)
    return rc
