"""Decode the event stream incrementally, across HTTP segment boundaries."""
import json


def iter_events(response):
    line = bytearray()
    data = []
    after_cr = False
    while chunk := response.read1(8192):
        for byte in chunk:
            if after_cr and byte == 10:
                after_cr = False
                continue
            after_cr = byte == 13
            if byte not in (10, 13):
                line.append(byte)
                continue
            if not line and data:
                payload = b"\n".join(data)
                data.clear()
                if payload == b"[DONE]":
                    return
                yield json.loads(payload)
            elif line == b"data" or line.startswith(b"data:"):
                value = line.partition(b":")[2]
                data.append(bytes(value[1:] if value.startswith(b" ") else value))
            line.clear()
    raise EOFError("completion stream closed before [DONE]")
