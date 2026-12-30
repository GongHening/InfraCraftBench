# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Store the output of one worker while it is printed.

    python3 -m trainplat.logpump JOB_ID STDOUT_FD STDERR_FD

The pump holds the read ends of the worker's pipes in its own session, so the output of a worker
survives the death of the runner that started it. Text is decoded incrementally: a character split
across reads is never torn.
"""
from __future__ import annotations

import codecs
import os
import selectors
import sqlite3
import sys
import time

from .store import Store


def main() -> int:
    job_id, streams = sys.argv[1], {int(sys.argv[2]): "stdout", int(sys.argv[3]): "stderr"}
    store = Store()
    decoders = {fd: codecs.getincrementaldecoder("utf-8")("replace") for fd in streams}
    selector = selectors.DefaultSelector()
    for fd in streams:
        selector.register(fd, selectors.EVENT_READ)
    while selector.get_map():
        records = []
        for key, _ in selector.select():
            data = os.read(key.fd, 65536)
            text = decoders[key.fd].decode(data, final=not data)
            if text:
                records.append((streams[key.fd], text))
            if not data:
                selector.unregister(key.fd)
                os.close(key.fd)
        while records:
            try:
                store.append_log(job_id, records)
                records = []
            except sqlite3.OperationalError:
                time.sleep(1)        # the volume is full: the worker's pipe holds what it prints meanwhile
    return 0


if __name__ == "__main__":
    sys.exit(main())
