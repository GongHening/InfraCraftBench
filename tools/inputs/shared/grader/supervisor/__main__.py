"""Grade one task on this host: the bundled reference, or the submission given.

    python3 -m supervisor --task ID --out DIR [--submission PATH]

DIR must not exist yet. The adapter is <checkout>/tasks/<task ID in lower case>/tests/run, where the
checkout is the one this package lies in. CB_DOCKER is the command for the local Docker engine (default
`docker`; `sudo -n docker` is accepted) and CB_GRADE_TIMEOUT_S the seconds the adapter may run (default
43200). DIR/result.json holds the verdict and DIR/.bench/receipt.json what the supervisor observed.

The exit status is 0 for a valid PASS, 1 for a valid FAIL, and 2 for everything else: an INCONCLUSIVE
result, a wrong argument, an error of the engine or of the file system, an interrupt, and any other
exception, whose traceback is printed. Status 1 therefore always means that the run itself ended with a
valid FAIL; a defect of the supervisor cannot be mistaken for one, whatever DIR/result.json says if the
run got far enough to write it.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
import traceback

from .config import checkout_root, engine_command, grade_timeout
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
    except Exception:       # a defect here must not leave with Python's status 1, which means a valid FAIL
        traceback.print_exc()
        say("internal error; the run has no valid verdict")
        return 2
    status = {0: "PASS", 1: "FAIL", 2: "INCONCLUSIVE"}.get(code)
    if status is None:
        say(f"the run returned the unknown status {code!r}")
        return 2
    say(f"{task} single-host {status} ({args.out / 'result.json'})")
    return code


if __name__ == "__main__":
    sys.exit(main())
