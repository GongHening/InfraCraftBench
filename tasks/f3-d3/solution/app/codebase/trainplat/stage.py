# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The first moment of a rank's process: it waits until the agent has put it on record, then becomes the rank.

    python3 -I stage.py FD PROGRAM [ARGUMENT ...]

FD is the read end of a pipe of which only the agent has the write end. A byte means that the process
is on record. If the agent dies before that, the pipe ends and so does this process: a rank that nobody
could find again never trains. Pid and start time stay the same when it becomes the rank.
"""
from __future__ import annotations

import os
import signal
import sys


def main() -> int:
    gate, command = int(sys.argv[1]), sys.argv[2:]
    if os.read(gate, 1) == b"":
        return 1
    os.close(gate)
    for name in ("SIGPIPE", "SIGXFSZ"):                  # Python ignores them, and that would be passed on
        signal.signal(getattr(signal, name), signal.SIG_DFL)
    os.execv(command[0], command)


if __name__ == "__main__":
    sys.exit(main())
