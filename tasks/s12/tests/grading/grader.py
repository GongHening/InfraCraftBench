"""Source digest and verdict rules of the S12 evaluator."""
import hashlib
import traceback

import evidence
import predicates

IGNORED = {".git", ".idd-build", "target", "__pycache__", ".pytest_cache", "node_modules"}
ARTIFACTS = ("sdk/python/sdk-testee", "sdk/python/sdk-load", "sdk/java/sdk-testee", "sdk/java/sdk-load")


class InvalidSubmission(ValueError):
    """A source tree that cannot be graded. Found before any participant code runs."""


def source_digest(root):
    """SHA-256 over (relative path, file digest) of the clean source tree; rejects links and specials."""
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        if path.is_symlink():
            raise InvalidSubmission("symbolic link in the submission: " + str(relative))
        if path.is_dir():
            continue
        if not path.is_file():
            raise InvalidSubmission("special file in the submission: " + str(relative))
        digest.update(relative.as_posix().encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest() + b"\n")
    return digest.hexdigest()


def verdict(states):
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(state == "PASS" for state in states) else "INCONCLUSIVE"


def judge(function, argument):
    """(status, detail) of one predicate application."""
    try:
        return "PASS", function(argument)
    except evidence.Violation as error:
        return "FAIL", str(error)
    except evidence.Missing as error:
        return "INCONCLUSIVE", str(error)
    except Exception as error:  # noqa: BLE001 - an evaluator defect must not crash the run
        return "VERIFIER_BUG", "%s: %s | %s" % (type(error).__name__, error, traceback.format_exc(limit=3))


def judge_check(identifier, view):
    """A predicate passes only if every channel that it needs was collected."""
    status, detail = judge(predicates.PREDICATES[identifier], view)
    broken = view.broken(predicates.NEEDS[identifier])
    if broken and status != "FAIL":
        return "INCONCLUSIVE", "not observed: " + "; ".join(broken[:5])
    return status, detail
