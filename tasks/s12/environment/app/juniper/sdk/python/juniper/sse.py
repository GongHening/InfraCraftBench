# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Incremental parser of text/event-stream responses."""


def events(stream, chunk_size=4096):
    """Yields the ``data`` payload (bytes) of every event of a byte stream."""
    pending = b""
    while True:
        block = stream.read1(chunk_size) if hasattr(stream, "read1") else stream.read(chunk_size)
        if not block:
            break
        pending += block
        while True:
            cut = pending.find(b"\n\n")
            if cut < 0:
                break
            raw, pending = pending[:cut], pending[cut + 2:]
            data = [line[5:].lstrip(b" ") for line in raw.split(b"\n") if line.startswith(b"data:")]
            if data:
                yield b"\n".join(data)
