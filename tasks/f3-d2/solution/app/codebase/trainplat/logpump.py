# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Append a worker's stdout and stderr to the job log, one JSON record per line.

The pump holds the read ends of the worker's pipes in its own session, so the output of a worker
survives the death of the runner that started it. A record's offset is the byte position of its
line in the file. Text is decoded incrementally: a character split across reads is never torn.
"""
from __future__ import annotations

import codecs
import json
import os
import selectors
import sys


def main() -> int:
    path, descriptors = sys.argv[1], {int(sys.argv[2]): "stdout", int(sys.argv[3]): "stderr"}
    os.makedirs(os.path.dirname(path), exist_ok=True)
    log = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    decoders = {fd: codecs.getincrementaldecoder("utf-8")("replace") for fd in descriptors}
    selector = selectors.DefaultSelector()
    for fd in descriptors:
        selector.register(fd, selectors.EVENT_READ)

    def append(fd, text):
        if text:
            os.write(log, (json.dumps({"stream": descriptors[fd], "text": text}) + "\n").encode())

    while selector.get_map():
        for key, _ in selector.select():
            data = os.read(key.fd, 65536)
            if data:
                append(key.fd, decoders[key.fd].decode(data))
            else:
                append(key.fd, decoders[key.fd].decode(b"", final=True))
                selector.unregister(key.fd)
                os.close(key.fd)
    os.close(log)
    return 0


if __name__ == "__main__":
    sys.exit(main())
