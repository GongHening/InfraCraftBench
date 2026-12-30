"""Grade one task on this host: the bundled reference, or the submission given.

    python3 -m infracraftbench.runner --task ID --out DIR [--submission PATH]

DIR must not exist yet. The adapter is <checkout>/tasks/<task ID in lower case>/tests/test.sh, where the
checkout is the one this package lies in. CB_DOCKER is the command for the local Docker engine (default
`docker`; `sudo -n docker` is accepted) and CB_GRADE_TIMEOUT_S the seconds the adapter may run (default
43200). DIR/result.json holds the verdict and DIR/.bench/receipt.json what the supervisor observed.

The exit status is 0 for PASS and 1 for FAIL. Every submission that was run gets one of the two and a
score. Status 2 means that there is no result: a wrong argument, an engine that does not answer, an
interrupt, or an exception of the supervisor, whose traceback is printed. DIR/result.json of a
submission exists exactly when the status is 0 or 1. The bundled reference, which has no score, also
ends with 2 and an INCONCLUSIVE result.json when the grader's own checks of the run found a problem.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
import traceback

from ..paths import checkout_root
from .config import engine_command, grade_timeout
from .docker import DockerError
from .single_host import run_reference


def say(message):
    print(f"supervisor: {message}", flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="supervisor", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--task", required=True, help="task ID")
    parser.add_argument("--out", type=Path, required=True, help="fresh output directory")
    parser.add_argument("--submission", type=Path, help="submission to grade instead of the bundled reference")
    args = parser.parse_args(argv)
    # Task IDs are upper-case in a profile and in a result; only the directory name is lower-case.
    task = args.task.upper()
    try:
        code = run_reference(checkout_root(), task, args.out, submission=args.submission,
                             docker_command=engine_command(), timeout=grade_timeout())
    except (ValueError, OSError, DockerError) as error:
        say(str(error))
        return 2
    except KeyboardInterrupt:
        say("aborted")
        return 2
    except Exception:       # a defect here must not leave with Python's status 1, which means FAIL
        traceback.print_exc()
        say("internal error; the run has no result")
        return 2
    status = {0: "PASS", 1: "FAIL", 2: "INCONCLUSIVE"}.get(code)
    if status is None:
        say(f"the run returned the unknown status {code!r}")
        return 2
    if code == 2 and args.submission is not None:
        say(f"{task} was not graded; the reason is in {args.out / '.bench/receipt.json'}")
        return code
    say(f"{task} single-host {status} ({args.out / 'result.json'})")
    return code


if __name__ == "__main__":
    sys.exit(main())
