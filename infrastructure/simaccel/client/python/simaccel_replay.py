"""Optional per-device relay for retaining sampled Step results across client exits."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import partial
import json
import os
import re
import socketserver
import threading
import time

import simaccel

MAX_LINE = 131072
MAX_ATTEMPTS = 128
MAX_SAMPLES = 512
WORKERS = 16


@dataclass
class _Attempt:
    # Only the listener admits operations. The worker publishes its fields at done.set().
    done: threading.Event = field(default_factory=threading.Event)
    identity: dict | None = None
    samples: list = field(default_factory=list)
    position: int = 0
    sealed: bool = False
    unknown: bool = False


def _uint(n, bits=32):
    return type(n) is int and 0 <= n < (1 << bits)


def _valid_open(msg):
    return (msg.keys() == {"op", "key", "tag", "model", "lora", "temperature", "top_p", "seed"}
            and isinstance(msg["tag"], str) and 0 < len(msg["tag"]) <= simaccel.SA_TAG_MAX
            and msg["tag"].isascii() and "\0" not in msg["tag"]
            and _uint(msg["model"]) and _uint(msg["lora"]) and _uint(msg["seed"], 64)
            and type(msg["temperature"]) in (float, int) and 0 <= msg["temperature"] <= 2
            and type(msg["top_p"]) in (float, int) and 0 < msg["top_p"] <= 1)


def _valid_step(msg):
    return (msg.keys() == {"op", "key", "seq", "epoch", "flags", "pos", "keep", "in_tokens", "append_blocks"}
            and _uint(msg["seq"], 64) and _uint(msg["epoch"], 64)
            and all(_uint(msg[k]) for k in ("flags", "pos", "keep"))
            and all(isinstance(msg[k], list) and all(_uint(x) for x in msg[k])
                    for k in ("in_tokens", "append_blocks")) and bool(msg["in_tokens"]))


class Replay:
    def __init__(self, client, before_reply=None, observe=None):
        self.client = client
        self.before_reply = before_reply
        self.observe = observe
        self.attempts = {}
        self.lock = threading.Lock()

    def accept(self, msg):
        """Reserve in connection order. No device operation or wait holds this lock."""
        if (not isinstance(msg, dict) or not isinstance(msg.get("key"), str)
                or not re.fullmatch("[0-9a-f]{64}", msg["key"])):
            return {"status": "invalid"}
        op, key = msg.get("op"), msg["key"]
        with self.lock:
            item = self.attempts.get(key)
            if op == "open":
                if not _valid_open(msg):
                    return {"status": "invalid"}
                if item is not None:
                    return {"status": "conflict"}
                if len(self.attempts) >= MAX_ATTEMPTS:
                    return {"status": "full"}
                self.attempts[key] = item = _Attempt()
                return partial(self._open, item, msg)
            if op == "step":
                if not _valid_step(msg):
                    return {"status": "invalid"}
            elif op not in ("seal", "release") or msg.keys() != {"op", "key"}:
                return {"status": "invalid"}
            if item is None:
                return {"status": "ok" if op == "release" else "missing"}
            if op == "seal":
                item.sealed = True
                return partial(self._seal, item)
            if not item.done.is_set():
                return {"status": "busy"}
            if item.unknown:
                return {"status": "unknown"}
            if op == "release":
                if not item.sealed:
                    return {"status": "conflict"}
                del self.attempts[key]
                return {"status": "ok"}
            if (item.sealed or msg["seq"] != item.identity["seq"] or msg["epoch"] != item.identity["epoch"]
                    or msg["pos"] != item.position):
                return {"status": "conflict"}
            if len(item.samples) >= MAX_SAMPLES:
                return {"status": "full"}
            item.done.clear()
            return partial(self._step, item, msg)

    def _open(self, item, msg):
        try:
            info = self.client.device_info()
            models = {m.model: (m.model_id + b"-" + m.version).decode() for m in info.loaded[:info.n_loaded]}
            loras = {a.lora: (a.lora_id + b"-" + a.version).decode() for a in info.loaded_loras[:info.n_loaded_loras]}
            loras[0] = ""
            model, lora = msg["model"], msg["lora"]
            if model not in models or lora not in loras:
                return {"status": "device_error"}
            spec = (msg["tag"], model, lora, msg["temperature"], msg["top_p"], msg["seed"])
            (seq,), epoch = self.client.open_seqs([spec])
            try:
                # Even an open that raced Reset appears in the device's sequence history.
                if self.observe:
                    self.observe(dict(op="open", tag=msg["tag"], seq=seq, epoch=epoch))
                if epoch != info.epoch:
                    return {"status": "device_error"}
                item.identity = dict(seq=seq, epoch=epoch, tag=msg["tag"], model=model, lora=lora,
                                     release=models[model], adapter=loras[lora])
            finally:
                if item.identity is None:
                    self.client.close_seqs([seq])
            return {"status": "ok", **item.identity}
        except simaccel.SimAccelError:
            return {"status": "device_error"}
        finally:
            with self.lock:
                if item.identity is None:
                    # No Step can have been accepted for an unsuccessful open.
                    del self.attempts[msg["key"]]
                item.done.set()

    def _step(self, item, msg):
        # An unexpected native failure can leave an applied Step. Never turn that into an empty prefix.
        item.unknown = True
        try:
            tokens, blocks = msg["in_tokens"], msg["append_blocks"]
            try:
                (token,), step_id, elapsed, epoch = self.client.step(
                    [msg["seq"]], [msg["flags"]], [msg["pos"]], [len(tokens)], [msg["keep"]], [len(blocks)],
                    tokens, blocks)
            except simaccel.SimAccelError as error:
                item.unknown = not error.definite
                return {"status": "unknown" if item.unknown else "device_error"}
            sampled = not msg["flags"] & simaccel.SA_STEP_NO_SAMPLE
            if epoch != msg["epoch"] or bool(token) != sampled:
                return {"status": "unknown"}
            item.position += len(tokens)
            if sampled:
                item.samples.append({"pos_last": item.position - 1, "token": token})
            item.unknown = False
            event = dict(tag=item.identity["tag"], seq=msg["seq"], epoch=epoch, step_id=step_id,
                         pos_last=item.position - 1, token=token)
            if self.observe:
                self.observe(dict(op="step", **event))
            if sampled and self.before_reply:
                self.before_reply(event)
            return dict(status="ok", token=token, step_id=step_id, t_step_ns=elapsed, epoch=epoch)
        finally:
            item.done.set()

    @staticmethod
    def _seal(item):
        if not item.done.wait(.25):
            return {"status": "busy"}
        if item.unknown:
            return {"status": "unknown"}
        if item.identity is None:
            return {"status": "missing"}
        return {"status": "ok", **item.identity, "samples": item.samples}


def _read(conn):
    deadline = time.monotonic() + 2
    data = bytearray()
    while len(data) < MAX_LINE:
        conn.settimeout(max(0, deadline - time.monotonic()))
        chunk = conn.recv(min(16384, MAX_LINE - len(data)))
        if not chunk:
            break
        data.extend(chunk)
        if b"\n" in chunk:
            if data.endswith(b"\n"):
                return json.loads(data.decode())
            break
    raise ValueError("missing line terminator")


class ReplayServer(socketserver.UnixStreamServer):
    request_queue_size = 64

    def __init__(self, path, relay):
        self.relay = relay
        self.pool = ThreadPoolExecutor(max_workers=WORKERS)
        self.capacity = threading.BoundedSemaphore(WORKERS)
        super().__init__(path, None)

    def process_request(self, conn, address):
        # Admit each command before reading the next connection. A recovery request must
        # see an earlier open or Step even if its worker has not run yet.
        if not self.capacity.acquire(blocking=False):
            conn.close()
            return
        try:
            action = self.relay.accept(_read(conn))
        except (OSError, ValueError, RecursionError):
            action = {"status": "invalid"}
        self.pool.submit(self._respond, conn, action)

    def _respond(self, conn, action):
        try:
            reply = action() if callable(action) else action
            try:
                conn.settimeout(2)
                conn.sendall(json.dumps(reply, separators=(",", ":")).encode() + b"\n")
            except OSError:
                pass  # The application can die before, during or after the native call.
        except Exception:
            self.handle_error(conn, None)
        finally:
            conn.close()
            self.capacity.release()

    def server_close(self):
        super().server_close()
        self.pool.shutdown()


def serve(socket_path, *, before_reply=None, observe=None):
    """Run alongside a ready daemon. Only the process owner can supply callbacks.

    observe sees successful opens and Steps. before_reply runs after a sample is
    retained and observed, while the application still awaits its Step reply.
    """
    path = os.fspath(socket_path) + ".replay"
    with simaccel.Client(socket_path, connect_timeout_ms=1000, call_deadline_ms=2000,
                         step_deadline_ms=600000) as client:
        with ReplayServer(path, Replay(client, before_reply, observe)) as server:
            try:
                os.chmod(path, 0o666)
                server.serve_forever()
            finally:
                os.unlink(path)


if __name__ == "__main__":
    import sys
    serve(sys.argv[1])
