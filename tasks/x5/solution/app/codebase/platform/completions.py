# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Bind the region's one in-flight device execution to its local journal."""
from __future__ import annotations

import json
import mmap
import secrets
import socket
import struct

from journal import digest, encoded
from lease import APIError


PENDING = "pending-completion"
MAX_TOKENS = 512
TOKEN = struct.Struct("=I")
CAPACITY = MAX_TOKENS * TOKEN.size
MAX_LINE = 131072


def response(tokenizer, header, tokens):
    """Decode identically for the live stream and the device's sealed samples."""
    parts = []
    with tokenizer.stream(header["stops"]) as stream:
        for count, token in enumerate(tokens, 1):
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


def rpc(path, operation):
    """One public replay socket exchange. Silence never means that the Step did no work."""
    try:
        with socket.socket(socket.AF_UNIX) as sock:
            sock.settimeout(2)
            sock.connect(str(path) + ".replay")
            sock.sendall(encoded(operation) + b"\n")
            with sock.makefile("rb") as reader:
                line = reader.readline(MAX_LINE + 1)
        if len(line) > MAX_LINE or not line.endswith(b"\n"):
            raise APIError("UNAVAILABLE")
        reply = json.loads(line)
        if not isinstance(reply, dict):
            raise APIError("UNAVAILABLE")
        return reply
    except (OSError, ValueError) as error:
        raise APIError("UNAVAILABLE") from error


def checked(condition):
    if not condition:
        raise APIError("UNAVAILABLE")


def capability(header):
    # The random nonce distinguishes separate attempts of an unfinished unit.
    # The input fingerprint, tenant, region and pinned release are immutable.
    return digest(encoded({k: v for k, v in header.items() if k not in ("key", "seq")}))


class Replay:
    def __init__(self, ledger, device_socket, header):
        self.ledger = ledger
        self.socket = device_socket
        self.header = header
        self.path = ledger.journal.directory / PENDING
        self.unit = tuple(header["unit"])
        self.tag = self.unit[0] + "/" + header["response"]["id"]
        checked(header["region"] == ledger.region and header["key"] == capability(header))

    @classmethod
    def prepare(cls, ledger, device_socket, header, model, lora, epoch):
        header.update(region=ledger.region, nonce=secrets.token_hex(32), model=model, lora=lora, epoch=epoch)
        header["key"] = capability(header)
        replay = cls(ledger, device_socket, header)
        replay.save()
        return replay

    @classmethod
    def pending(cls, ledger, device_socket):
        path = ledger.journal.directory / PENDING
        path.with_suffix(".tmp").unlink(missing_ok=True)
        for pending in (path, path.with_suffix(".done")):
            if pending.exists():
                return cls(ledger, device_socket, json.loads(pending.read_bytes()[CAPACITY:]))

    def save(self):
        # Atomic under process death on the surviving journal mount. No Step is
        # sent until OpenSeq's identity has replaced the preparation record.
        staging = self.path.with_suffix(".tmp")
        staging.write_bytes(bytes(CAPACITY) + encoded(self.header))
        staging.replace(self.path)

    def call(self, op, **fields):
        return rpc(self.socket, dict(op=op, key=self.header["key"], **fields))

    def check_identity(self, reply):
        release, _, adapter = self.header["response"]["system_fingerprint"].partition("+")
        checked(reply.get("tag") == self.tag and reply.get("release") == release and reply.get("adapter") == adapter)
        for name in ("model", "lora", "epoch", "seq"):
            checked(type(reply.get(name)) is int and (name not in self.header or reply[name] == self.header[name]))
        checked(reply["seq"] > 0)

    def open(self, temperature, top_p, seed):
        reply = self.call("open", tag=self.tag, model=self.header["model"], lora=self.header["lora"],
                          temperature=temperature, top_p=top_p, seed=seed)
        checked(reply.get("status") == "ok")
        self.check_identity(reply)
        self.header["seq"] = reply["seq"]
        self.save()

    def step(self, flags, pos, keep, in_tokens, append_blocks, slot):
        reply = self.call("step", seq=self.header["seq"], epoch=self.header["epoch"], flags=flags,
                          pos=pos, keep=keep, in_tokens=in_tokens, append_blocks=append_blocks)
        token = reply.get("token")
        checked(reply.get("status") == "ok" and reply.get("epoch") == self.header["epoch"]
                and type(token) is int and (token == 0 if slot is None else 0 < token < 32768))
        if slot is not None:
            TOKEN.pack_into(*slot, token)
        return token

    def seal(self):
        """Fence any outstanding call. Validate the device result against every delivered sample."""
        reply = self.call("seal")
        if reply.get("status") == "missing" and "seq" not in self.header:
            # Even a lost OpenSeq acknowledgement could not have authorized a Step.
            return []
        checked(reply.get("status") == "ok")
        self.check_identity(reply)
        samples = reply.get("samples")
        checked(isinstance(samples, list) and len(samples) <= self.header["maximum"])
        checked("seq" in self.header or not samples)
        tokens = []
        for index, sample in enumerate(samples):
            checked(isinstance(sample, dict) and type(sample.get("pos_last")) is int
                    and sample["pos_last"] == self.header["prompt"] - 1 + index
                    and type(sample.get("token")) is int and 0 < sample["token"] < 32768)
            tokens.append(sample["token"])
        saved = [value for value, in TOKEN.iter_unpack(self.path.read_bytes()[:CAPACITY])]
        delivered = saved.index(0) if 0 in saved else len(saved)
        checked(not any(saved[delivered:]) and saved[:delivered] == tokens[:delivered]
                and delivered <= len(tokens) <= delivered + 1)
        if "seq" not in self.header:
            # Open succeeded but its reply was lost. Keep the recovered
            # handle for cleanup even if the following release also times out.
            self.header["seq"] = reply["seq"]
            self.save()
        return tokens

    def execute(self, tokenizer, samples):
        with self.path.open("r+b") as file, mmap.mmap(file.fileno(), CAPACITY, access=mmap.ACCESS_WRITE) as buffer:
            result = response(tokenizer, self.header, samples(buffer))
        tokens = self.seal()
        checked(result is not None and result["usage"]["completion_tokens"] == len(tokens))
        self.ledger.complete(*self.unit, result)
        self.release()
        return result

    def release(self):
        # A process may die after the device forgets the result but before
        # unlink. The rename proves that commit or prefix disposal is final.
        done = self.path.with_suffix(".done")
        if self.path.exists():
            self.path.replace(done)
        checked(self.call("release").get("status") == "ok")
        done.unlink()

    def recover(self, tokenizer):
        if self.path.with_suffix(".done").exists():
            self.release()
            return
        tenant, key, fingerprint = self.unit
        with self.ledger.journal.lock:
            committed = self.ledger.replay(tenant, key, fingerprint)
            if committed is None:
                # Keep this unit's spending rights unavailable to grant and
                # rebalance while the device is still settling its last Step.
                self.ledger.reserved[tenant, key] = self.header["prompt"] + self.header["maximum"], self
        if committed is None:
            tokens = self.seal()
            result = response(tokenizer, self.header, tokens)
            if result is not None:
                checked(result["usage"]["completion_tokens"] == len(tokens))
                self.ledger.complete(*self.unit, result)
            else:
                self.ledger.abort(tenant, key, self)
        else:
            checked(all(committed.get(k) == v for k, v in self.header["response"].items()))
        self.release()
