"""The errors of the oracle and the exit codes of the command line (simaccel.md, section 15).

Every error that the oracle itself detects is an `OracleError` with a short `kind` and an `exit_code`; the command line
prints `simaccel-oracle: <kind>: <message>` on stderr, nothing on stdout, and exits with the code:

    0   success
    1   internal error: a bug, or a failure of the core that no input can explain
    2   usage: an unknown flag, a missing value or flag, --messages and --prompt-tokens together or neither, --lora without
        --lora-version or the other way round
    3   bad number: --temperature, --top-p, --seed, --max-tokens or --salt-fd is not a number of the kind it must be, or
        is out of range
    4   bad input: an unreadable or malformed --messages / --prompt-tokens file, a role other than system, user or
        assistant, an empty prompt, a token id outside the vocabulary, an invalid --stop string, a --lora or --lora-version
        that is not a name (1 to 31 characters of A-Z a-z 0-9 . _ -, the first a letter or a digit)
    5   unknown model: --model names no release of the device model table
    6   context: the prompt does not fit the model's context, or prompt_tokens + max_tokens - 1 exceeds it
    7   salt: the --salt-fd descriptor cannot be read, holds fewer than 16 bytes or is not 16 raw bytes or 32 hex digits
    8   installation: the core library, the tokenizer library or the vocabulary is missing or inconsistent, or the
        self-test of the core fails

No message of any of these errors contains the salt or any part of it.
"""
from __future__ import annotations

EXIT_OK = 0
EXIT_INTERNAL = 1
EXIT_USAGE = 2
EXIT_NUMBER = 3
EXIT_INPUT = 4
EXIT_MODEL = 5
EXIT_CONTEXT = 6
EXIT_SALT = 7
EXIT_INSTALL = 8


class OracleError(Exception):
    """Base class: `kind` names the class of the error, `exit_code` is the exit status of the command line."""

    kind = "internal error"
    exit_code = EXIT_INTERNAL

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message

    def __str__(self) -> str:
        return self.message


class InternalError(OracleError):
    kind = "internal error"
    exit_code = EXIT_INTERNAL


class UsageError(OracleError):
    kind = "usage"
    exit_code = EXIT_USAGE


class BadNumberError(OracleError, ValueError):
    kind = "bad number"
    exit_code = EXIT_NUMBER


class BadInputError(OracleError, ValueError):
    kind = "bad input"
    exit_code = EXIT_INPUT


class UnknownModelError(OracleError, ValueError):
    kind = "unknown model"
    exit_code = EXIT_MODEL


class ContextError(OracleError, ValueError):
    kind = "context"
    exit_code = EXIT_CONTEXT


class SaltError(OracleError, ValueError):
    kind = "salt"
    exit_code = EXIT_SALT


class InstallationError(OracleError):
    kind = "installation"
    exit_code = EXIT_INSTALL


class CoreError(OracleError):
    """A call of the device core failed (code, reason and index as in sac_err). Raised inside the oracle for failures
    that the oracle has not mapped to a more specific error; reaching the command line, it is an internal error."""

    kind = "internal error"
    exit_code = EXIT_INTERNAL

    def __init__(self, call: str, code: int, reason: int, index: int, message: str):
        super().__init__(f"{call} failed: code {code}, reason {reason}, index {index}: {message}")
        self.call, self.code, self.reason, self.index, self.core_message = call, code, reason, index, message
