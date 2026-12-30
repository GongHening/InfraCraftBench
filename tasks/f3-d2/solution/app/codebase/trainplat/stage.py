# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The first moment of a worker process: it waits until the runner has put it on record, then becomes the worker.

    python3 -I stage.py JOB_FILE FD

FD is the read end of a pipe of which only the runner has the write end. A byte means that the
process is on record. If the runner dies before that, the pipe ends and so does this process: a worker
that nobody could find again never trains. Pid and start time stay the same when it becomes the worker.
"""
from __future__ import annotations

import os
import signal
import sys

WORKER = "/opt/infracraftbench/torch-venv/bin/python"
SCRIPT = "/opt/idd/train/train.py"


def main() -> int:
    job_file, gate = sys.argv[1], int(sys.argv[2])
    if os.read(gate, 1) == b"":
        return 1
    os.close(gate)
    for name in ("SIGPIPE", "SIGXFSZ"):                  # Python ignores them, and that would be passed on
        signal.signal(getattr(signal, name), signal.SIG_DFL)
    os.execv(WORKER, [WORKER, SCRIPT, "--job", job_file])


if __name__ == "__main__":
    sys.exit(main())
