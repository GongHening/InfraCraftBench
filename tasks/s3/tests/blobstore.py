"""Evaluator-owned BlobStore v2 for the Juniper training platform."""
import argparse
import contextlib
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
from pathlib import Path
import tempfile
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit
import uuid


def sync_dir(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Server(ThreadingHTTPServer):
    # Eight shard uploads and their control requests can connect at once.
    request_queue_size = 64


class BlobStore:
    def __init__(self, root, addr, token, scope, aggregate=400000000, per_connection=100000000):
        self.root, self.token, self.scope = Path(root), token, scope
        self.aggregate, self.per_connection = aggregate, per_connection
        self.objects, self.uploads = self.root / "objects", self.root / "uploads"
        self.objects.mkdir(parents=True, exist_ok=True)
        self.uploads.mkdir(exist_ok=True)
        self.lock = threading.RLock()
        self.trace = (self.root / "blob.jsonl").open("xb", buffering=0)
        self.index, self.active = {}, {}
        self.installed = {}
        # Job-scoped admission is independent of PUT lifetime. Remember the
        # retired attempts so that replaying a lease request cannot revive one.
        self.epochs = {}
        self.manifest_window = None
        self.on_manifest_install = None
        self.global_next = 0.
        self.fault_until = 0
        self.fault_active = False
        self.release_timer = None
        self.first_shard_faults = {}
        self.server = Server(addr, self.handler())
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def event(self, op, **args):
        with self.lock:
            self.trace.write((json.dumps(dict(at_ns=time.monotonic_ns(), role="blobstore", op=op, **args), separators=(",", ":"))+"\n").encode())

    def start(self):
        self.thread.start()

    def close(self):
        if self.manifest_window:
            self.manifest_window.close()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        with self.lock:
            if self.release_timer:
                self.release_timer.cancel()
                self.release_timer = None
            self.trace.close()

    def valid(self, key):
        parts = key.split("/")
        return (all(p and p not in (".", "..") and "\0" not in p for p in parts)
                and (not self.scope or key == self.scope or key.startswith(self.scope + "/")))

    def grant(self, job, attempt):
        with self.lock:
            grants = self.epochs.setdefault(job, {})
            if attempt in grants and grants[attempt] != len(grants):
                self.event("epoch_retired", job=job, attempt=attempt, epoch=grants[attempt])
                return None
            if attempt not in grants:
                grants[attempt] = len(grants) + 1
                self.event("epoch_grant", job=job, attempt=attempt, epoch=grants[attempt])
            return grants[attempt]

    def current(self, key, epoch):
        # Caller holds the same lock across validation and the actual mutation.
        return epoch > 0 and epoch == len(self.epochs.get(key.split("/", 1)[0], {}))

    def delay(self, count, next_time):
        # Shared virtual finish times enforce aggregate rate even when several
        # sockets write simultaneously. Idle time cannot accrue unbounded credit.
        now = time.monotonic()
        with self.lock:
            if self.aggregate:
                self.global_next = max(now, self.global_next) + count / self.aggregate
            local_end = max(now, next_time) + (count / self.per_connection if self.per_connection else 0)
            end = max(self.global_next, local_end)
        if end > now:
            time.sleep(end-now)
        return local_end

    def inject_503(self, duration):
        with self.lock:
            if self.release_timer:
                self.release_timer.cancel()
            self.fault_until = time.monotonic_ns() + int(duration*1e9)
            self.fault_active = True
            # Requests that predate the injection fail on the next transfer block.
            for upload in self.active.values():
                upload["truncate"] = True
            self.event("fault_begin", until_ns=self.fault_until, kind="blob_503")
            remaining = max(0, (self.fault_until-time.monotonic_ns())/1e9)
            self.release_timer = threading.Timer(remaining, self.release_503, args=(self.fault_until,))
            self.release_timer.daemon = True
            self.release_timer.start()

    def release_503(self, deadline):
        with self.lock:
            if not self.release_timer or deadline != self.fault_until:
                return
            self.fault_active = False
            self.release_timer = None
            self.event("fault_release", expected_ns=deadline, kind="blob_503")

    def arm_first_shard_503(self, step, duration):
        if step < 0 or duration <= 0:
            raise ValueError("invalid first-shard fault")
        with self.lock:
            self.first_shard_faults[str(step)] = duration

    def apply_first_shard_503(self, key, transfer, epoch):
        parts = key.split("/")
        if (len(parts) != 4 or parts[0] != self.scope or
                parts[2] not in {"rank-0", "rank-1", "rank-2", "rank-3"}):
            return
        duration = self.first_shard_faults.pop(parts[1], None)
        if duration is not None:
            self.event("first_shard_put", key=key, transfer=transfer, epoch=epoch)
            self.inject_503(duration)
            return True
        return False

    def handler(self):
        owner = self
        class Handler(BaseHTTPRequestHandler):
            disable_nagle_algorithm = True

            def log_message(self, *_):
                pass

            def reply(self, status, body=b"", headers=None, length=None):
                self.send_response(status)
                for key, value in (headers or {}).items():
                    self.send_header(key, str(value))
                self.send_header("Content-Length", str(len(body) if length is None else length))
                self.end_headers()
                if body and self.command != "HEAD":
                    self.wfile.write(body)

            def epoch(self):
                fields = self.headers.get_all("X-Write-Epoch", [])
                if len(fields) != 1 or not re.fullmatch(r"[1-9][0-9]{0,18}", fields[0]):
                    return 0
                return int(fields[0])

            def acquire(self, job):
                if not re.fullmatch(r"[a-z0-9-]{1,96}", job) or not owner.valid(job):
                    return self.reply(403)
                try:
                    length = int(self.headers["Content-Length"])
                    if not 1 <= length <= 4096:
                        raise ValueError()
                    payload = json.loads(self.rfile.read(length))
                    if not isinstance(payload, dict) or set(payload) != {"attempt_id"}:
                        raise ValueError()
                    attempt = payload["attempt_id"]
                    if not isinstance(attempt, str) or not re.fullmatch(r"[a-z0-9-]{1,96}", attempt):
                        raise ValueError()
                except (TypeError, ValueError):
                    return self.reply(400)
                if owner.manifest_window:
                    owner.manifest_window.before_grant(job, attempt)
                epoch = owner.grant(job, attempt)
                if epoch is None:
                    return self.reply(409)
                return self.reply(200, json.dumps({"epoch": epoch}).encode(), {"Content-Type": "application/json"})

            def dispatch(self):
                parts = urlsplit(self.path)
                if self.headers.get("Authorization") != "Bearer " + owner.token:
                    return self.reply(403)
                if self.command == "POST":
                    if not parts.path.startswith("/epochs/"):
                        return self.reply(404)
                    return self.acquire(unquote(parts.path[len("/epochs/"):]))
                if parts.path == "/objects" and self.command == "GET":
                    prefix = parse_qs(parts.query).get("prefix", [""])[0]
                    if owner.scope and not (prefix == owner.scope or prefix.startswith(owner.scope + "/")):
                        return self.reply(403)
                    with owner.lock:
                        rows = [dict(key=k, **v) for k,v in sorted(owner.index.items()) if k.startswith(prefix)]
                    owner.event("list", prefix=prefix, objects=rows)
                    return self.reply(200,json.dumps({"objects":rows}).encode(), {"Content-Type":"application/json"})
                if not parts.path.startswith("/objects/"):
                    return self.reply(404)
                key = unquote(parts.path[len("/objects/"):])
                if not owner.valid(key):
                    return self.reply(400)
                path = owner.objects / key
                if self.command == "PUT":
                    return self.put(key, path)
                with owner.lock:
                    row = owner.index.get(key)
                    if self.command == "DELETE":
                        epoch = self.epoch()
                        if not owner.current(key, epoch):
                            owner.event("delete_rejected", key=key, epoch=epoch, status=409)
                            return self.reply(409)
                        if row:
                            path.unlink()
                            sync_dir(path.parent)
                            del owner.index[key]
                        owner.event("delete", key=key, epoch=epoch, old_version=row and row["version"])
                        return self.reply(204)
                    if row is None:
                        return self.reply(404)
                    source = path.open("rb")
                with source:
                    headers = {"ETag": '"%s"' % row["sha256"], "X-Object-Version":row["version"]}
                    self.reply(200,headers=headers,length=row["bytes"])
                    owner.event(self.command.lower(),key=key,**row)
                    if self.command == "GET":
                        deadline = time.monotonic()
                        for block in iter(lambda:source.read(1 << 20),b""):
                            deadline = owner.delay(len(block),deadline)
                            self.wfile.write(block)

            def put(self,key,path):
                try:
                    size = int(self.headers["Content-Length"])
                    if not 0 <= size <= 8 * 1024**3:
                        raise ValueError()
                except (TypeError, ValueError):
                    return self.reply(400)
                transfer = uuid.uuid4().hex
                epoch = self.epoch()
                window = owner.manifest_window
                intercepted = False
                with owner.lock:
                    if not owner.current(key, epoch):
                        owner.event("put_complete", key=key, transfer=transfer, epoch=epoch, status=409, bytes=0)
                        return self.reply(409)
                    truncate_this = owner.apply_first_shard_503(key, transfer, epoch)
                    if owner.fault_active and not truncate_this:
                        owner.event("put_complete",key=key,transfer=transfer,epoch=epoch,status=503,bytes=0)
                        return self.reply(503)
                    try:
                        fd, name = tempfile.mkstemp(dir=owner.uploads)
                    except OSError as error:
                        owner.event("put_complete", key=key, transfer=transfer, status=503,
                                    bytes=0, errno=error.errno)
                        return self.reply(503)
                    upload = {"truncate": False, "key": key, "bytes": 0}
                    owner.active[transfer] = upload
                    owner.event("put_start",key=key,transfer=transfer,size=size,epoch=epoch)
                digest, count, deadline = hashlib.sha256(), 0, time.monotonic()
                try:
                    with os.fdopen(fd,"wb",buffering=0) as out:
                        while count < size:
                            if upload["truncate"] or (truncate_this and count):
                                raise EOFError("injected partial upload")
                            limit = min(1 << 20, size-count)
                            if truncate_this:
                                limit = min(limit, max(1, size // 2))
                            block = self.rfile.read(limit)
                            if not block:
                                raise EOFError("short upload")
                            deadline = owner.delay(len(block),deadline)
                            written = out.write(block)
                            count += written
                            digest.update(block[:written])
                            with owner.lock:
                                upload["bytes"] = count
                                owner.event("upload_write",key=key,transfer=transfer,bytes=count)
                            if written != len(block):
                                raise OSError("the object staging write was short")
                        os.fsync(out.fileno())
                    # Wait outside the mutation lock. The old HTTP client can
                    # die while this server still owns a complete upload.
                    if window and window.claim(key, transfer):
                        intercepted = True
                        if window.before and not window.cut(Path(name), epoch):
                            owner.event("put_complete", key=key, transfer=transfer, epoch=epoch,
                                        status=408, bytes=count, sha256=digest.hexdigest())
                            return
                    with owner.lock:
                        if not owner.current(key, epoch):
                            owner.event("put_complete", key=key, transfer=transfer, epoch=epoch,
                                        status=409, bytes=count, sha256=digest.hexdigest())
                            if not intercepted:
                                self.reply(409)
                            return
                        if upload["truncate"]:
                            raise EOFError("interrupted upload")
                        path.parent.mkdir(parents=True,exist_ok=True)
                        os.replace(name,path)
                        sync_dir(path.parent)
                        version = uuid.uuid4().hex
                        row = {"bytes": count, "sha256":digest.hexdigest(), "version":version}
                        owner.index[key] = row
                        owner.event("put_complete",key=key,transfer=transfer,status=201,epoch=epoch,**row)
                        owner.installed[key] = time.monotonic_ns()
                        if owner.on_manifest_install and key.endswith("/manifest.json"):
                            owner.on_manifest_install(key, epoch, owner.installed[key])
                    if intercepted:
                        if not window.before:
                            window.cut(path, epoch)
                        # Suppress the reply independently of TCP close timing.
                        return
                    with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                        self.reply(201,headers={"X-Object-Version":version})
                except (EOFError, OSError):
                    owner.event("put_complete",key=key,transfer=transfer,epoch=epoch,status=503,bytes=count,
                                sha256=digest.hexdigest())
                    with contextlib.suppress(OSError):
                        self.reply(503)
                finally:
                    Path(name).unlink(missing_ok=True)
                    with owner.lock:
                        del owner.active[transfer]
                        owner.event("upload_closed",key=key,transfer=transfer)
                    if intercepted:
                        window.finished.set()

            def serve(self):
                try:
                    self.dispatch()
                except (BrokenPipeError, ConnectionResetError):
                    pass
            do_GET = do_HEAD = do_PUT = do_DELETE = do_POST = serve
        return Handler


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--scope", required=True)
    p.add_argument("--token-file", type=Path, required=True)
    a = p.parse_args()
    store = BlobStore(a.root, (a.host, a.port), a.token_file.read_text().strip(), a.scope)
    store.server.serve_forever()
