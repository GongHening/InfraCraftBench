# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Recover an interrupted local inference result before opening the platform to traffic."""
from contextlib import contextmanager
import json
import mmap
import struct

from journal import encoded


# Device access is serialized. The one in-flight call owns this region's file
# until the execution and its replay body commit together in the journal.
PENDING = "pending-completion"
MAX_TOKENS = 512
TOKEN = struct.Struct("=I")
CAPACITY = MAX_TOKENS * TOKEN.size


def response(tokenizer, header, tokens):
    """Decode identically for a live sequence and a saved prefix of device outputs."""
    parts = []
    with tokenizer.stream(header["stops"]) as stream:
        for count, token in enumerate(tokens, 1):
            if token == 0:  # StepResponse never samples zero. This slot has no result.
                return None
            if token == header["eos"]:
                parts.append(stream.finish())
                reason = "stop"
                break
            parts.append(stream.push(token))
            if stream.stopped:
                reason = "stop"
                break
            if count == header["maximum"]:
                parts.append(stream.finish())
                reason = "length"
                break
        else:
            return None
    prompt = header["prompt"]
    return {**header["response"],
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "".join(parts)},
                         "finish_reason": reason}],
            "usage": {"prompt_tokens": prompt, "completion_tokens": count, "total_tokens": prompt + count}}


@contextmanager
def output_buffer(ledger, header):
    if ledger is None:
        yield None
        return
    path = ledger.journal.directory / PENDING
    staging = path.with_suffix(".tmp")
    staging.write_bytes(bytes(CAPACITY) + encoded(header))
    staging.replace(path)
    # MAP_SHARED survives a platform process exit while the journal mount
    # and host remain available. This is not a power-loss protocol.
    with path.open("r+b") as file, mmap.mmap(file.fileno(), CAPACITY, access=mmap.ACCESS_WRITE) as buffer:
        yield buffer
    path.unlink()


def recover(ledger, tokenizer):
    """Called at startup and under the device lock after an interrupted call."""
    if ledger is None:
        return
    path = ledger.journal.directory / PENDING
    path.with_suffix(".tmp").unlink(missing_ok=True)
    if not path.exists():
        return
    raw = path.read_bytes()
    header = json.loads(raw[CAPACITY:])
    with ledger.journal.lock:
        if ledger.replay(*header["unit"]) is None:
            tokens = (value for value, in TOKEN.iter_unpack(raw[:CAPACITY]))
            result = response(tokenizer, header, tokens)
            if result is not None:
                ledger.complete(*header["unit"], result)
    path.unlink()
