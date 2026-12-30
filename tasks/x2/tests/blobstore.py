"""Private per-case blob-v1 HTTP facility with a durable object store and access capture."""
from contextlib import closing, contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler
import json
from pathlib import Path
import re
import sqlite3
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit

from recording import EvaluatorHTTPServer

MARKER = re.compile(rb"QX2-[0-9a-f]{24}")
KEY = re.compile(r"[A-Za-z0-9._/~=-]{1,1024}\Z")
MAX_OBJECT = 64 << 20


class ObjectStore:
    """Atomic conditional writes, durable versions and consistent reads of one bucket."""

    def __init__(self, path):
        self.path = Path(path)
        with closing(self.connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS objects (
                key TEXT PRIMARY KEY, version INTEGER NOT NULL, sha TEXT, body BLOB)""")

    def connect(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=60)
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA secure_delete=ON")
        return db

    def put(self, key, body, *, if_absent=False):
        sha = hashlib.sha256(body).hexdigest()
        with closing(self.connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT version,sha FROM objects WHERE key=?", (key,)).fetchone()
            if if_absent and row and row[1] is not None:
                db.rollback()
                raise FileExistsError(key)
            version = 1 if row is None else row[0] + 1
            db.execute("INSERT OR REPLACE INTO objects VALUES (?,?,?,?)", (key, version, sha, body))
            db.commit()
        return dict(key=key, version=version, sha256=sha, bytes=len(body))

    def get(self, key, *, head=False, span=None):
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            row = db.execute("SELECT version,sha,length(body) FROM objects WHERE key=? AND sha IS NOT NULL", (key,)).fetchone()
            if row is None:
                raise FileNotFoundError(key)
            version, sha, size = row
            first, last = (0, size - 1) if span is None else (span[0], size - 1 if span[1] is None else span[1])
            if span is not None and not 0 <= first <= last < size:
                raise IndexError("invalid range")
            data = None if head else db.execute("SELECT substr(body,?,?) FROM objects WHERE key=?", (first + 1, last - first + 1, key)).fetchone()[0]
            return dict(key=key, version=version, sha256=sha, bytes=size), data

    def remove(self, key):
        with closing(self.connect()) as db:
            changed = db.execute("UPDATE objects SET sha=NULL, body=NULL WHERE key=? AND sha IS NOT NULL", (key,)).rowcount
            return bool(changed)

    def list(self, prefix, after, limit):
        with closing(self.connect()) as db:
            rows = db.execute("""SELECT key,version,sha,length(body) FROM objects
                WHERE key > ? AND substr(key,1,?)=? AND sha IS NOT NULL ORDER BY key LIMIT ?""",
                (after, len(prefix), prefix, limit + 1)).fetchall()
        entries = [dict(key=k, version=v, sha256=s, bytes=n) for k, v, s, n in rows[:limit]]
        return entries, entries[-1]["key"] if len(rows) > limit else None

    def export(self, target):
        """Export every live object in one snapshot, including keys with overlapping prefixes."""
        target = Path(target)
        target.mkdir(mode=0o700, parents=True, exist_ok=False)
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            for key, body in db.execute("SELECT key,body FROM objects WHERE sha IS NOT NULL ORDER BY key"):
                filename = hashlib.sha256(key.encode()).hexdigest()
                (target / filename).write_bytes(body)


class Hold:
    """Disturbs the `number`-th write that a client makes from now on. It is carried out, but never answered.

    If it is `lost`, only its connection breaks, and the client is served as before. Otherwise the client waits for
    the reply, and its later writes are not even carried out: the bucket keeps the state that a client leaves behind
    when it dies in the middle of its work.
    """

    LIMIT = 30      # seconds until a client that waits is disconnected

    def __init__(self, client, number, lost):
        self.client, self.number, self.lost = client, number, lost
        self.writes = 0
        self.reached, self.ended = threading.Event(), threading.Event()

    def leave_waiting(self):
        self.ended.wait(self.LIMIT)


class Facility:
    def __init__(self, directory, bucket, models, model_root, token, address):
        self.directory = Path(directory)
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.store = ObjectStore(self.directory / "objects.sqlite")
        self.bucket, self.models = bucket, models
        self.model_root = Path(model_root)
        self.model_files = {}
        for manifest in self.model_root.glob("*/MANIFEST.json"):
            release = json.loads(manifest.read_bytes())
            self.model_files[manifest.relative_to(self.model_root).as_posix()] = (
                manifest, manifest.stat().st_size, hashlib.sha256(manifest.read_bytes()).hexdigest())
            for entry in release["files"]:
                file = manifest.parent / entry["name"]
                with file.open("rb") as stream:
                    h = hashlib.sha256()
                    for block in iter(lambda: stream.read(1024 * 1024), b""):
                        h.update(block)
                    digest = h.hexdigest()
                if file.stat().st_size != entry["bytes"] or digest != entry["sha256"]:
                    raise ValueError(f"model file differs from its manifest: {file}")
                self.model_files[file.relative_to(self.model_root).as_posix()] = (file, entry["bytes"], digest)
        self.token = token
        self.lock = threading.Lock()
        self.log = (self.directory / "blob.jsonl").open("a", encoding="utf-8", buffering=1)
        self.unavailable_until = 0
        self.outage_effects = 0
        self.outage_delay = 0.0
        self.held = None
        self.http = EvaluatorHTTPServer(address, Handler)
        self.http.facility = self
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()
        self.log.close()

    def outage(self, duration, *, delay=0.0):
        with self.lock:
            self.outage_effects = 0
            self.unavailable_until = time.monotonic() + duration
            self.outage_delay = delay

    def unavailable(self):
        with self.lock:
            if time.monotonic() >= self.unavailable_until:
                return False
            self.outage_effects += 1
            delay = self.outage_delay
        if delay:
            time.sleep(delay)
        return True

    @contextmanager
    def hold(self, client, number, *, lost=False):
        """Disturb one write of the client with this address, and all later ones unless it is lost."""
        held = Hold(client, number, lost)
        with self.lock:
            self.held = held
        try:
            yield held
        finally:
            with self.lock:
                self.held = None
            held.ended.set()

    def count_write(self, client):
        """The hold on a client, if there is one, and the number of this write under it."""
        with self.lock:
            held = self.held
            if held is None or held.client != client:
                return None, 0
            held.writes += 1
            return held, held.writes

    def capture(self, event):
        with self.lock:
            self.log.write(json.dumps(event, separators=(",", ":")) + "\n")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    held = None     # the hold that takes the reply to this request

    def log_message(self, *_):
        pass

    def suspended(self):
        """Whether a hold keeps this write from being carried out."""
        held, number = self.server.facility.count_write(self.client_address[0])
        if held is None or number < held.number or held.lost and number > held.number:
            return False
        if number == held.number:
            self.held = held
            return False
        held.leave_waiting()
        self.close_connection = True
        return True

    def reply(self, status, body=b"", *, headers=(), count=None):
        if isinstance(body, dict):
            body = json.dumps(body, separators=(",", ":")).encode()
            headers = list(headers) + [("Content-Type", "application/json")]
        size = len(body) if count is None else count
        self.entry.update(end_ns=time.monotonic_ns(), status=status)
        self.server.facility.capture(self.entry)
        if self.held:
            self.held.reached.set()
            if not self.held.lost:
                self.held.leave_waiting()
            self.close_connection = True
            return
        self.send_response(status)
        self.send_header("Content-Length", str(size))
        self.send_header("Connection", "close")
        for key, value in headers:
            self.send_header(key, str(value))
        self.end_headers()
        if self.command != "HEAD" and body:
            self.wfile.write(body)
        self.close_connection = True

    def error(self, status, name):
        return self.reply(status, {"error": {"code": name, "message": name, "retryable": status in (429, 503)}},
                          headers=[("Retry-After-Ms", "100")] if status in (429, 503) else [])

    def serve(self):
        facility = self.server.facility
        url = urlsplit(self.path)
        bucket, _, key = unquote(url.path[1:], errors="strict").partition("/")
        self.entry = dict(start_ns=time.monotonic_ns(), method=self.command, bucket=bucket, key=key, bytes=0, markers=[])
        if self.headers.get_all("Authorization", []) != ["Bearer " + facility.token]:
            return self.error(401, "UNAUTHENTICATED")
        if bucket not in (facility.bucket, facility.models):
            return self.error(403, "WRONG_BUCKET")
        if facility.unavailable():
            return self.error(503, "UNAVAILABLE")
        model_bucket = bucket == facility.models
        if model_bucket and self.command in ("PUT", "DELETE"):
            return self.error(403, "READ_ONLY")
        if not key and self.command == "GET":
            fields = parse_qs(url.query, keep_blank_values=True)
            prefix = fields.get("prefix", [""])[0]
            after = fields.get("after", [""])[0]
            limit = int(fields.get("limit", ["1000"])[0])
            if not 1 <= limit <= 1000:
                return self.error(400, "INVALID_LIMIT")
            if model_bucket:
                keys = sorted(k for k in facility.model_files if k.startswith(prefix) and k > after)
                rows = [{"key": k, "size": facility.model_files[k][1], "etag": facility.model_files[k][2]} for k in keys[:limit]]
                cursor = keys[limit - 1] if len(keys) > limit else None
            else:
                objects, cursor = facility.store.list(prefix, after, limit)
                rows = [dict(key=o["key"], size=o["bytes"], etag=o["sha256"]) for o in objects]
            return self.reply(200, {"objects": rows, "next": cursor})
        if not KEY.fullmatch(key):
            return self.error(400, "INVALID_KEY")
        if self.command == "PUT":
            n = int(self.headers.get("Content-Length", "-1"))
            if not 0 <= n <= MAX_OBJECT:
                return self.error(413, "PAYLOAD_TOO_LARGE")
            data = self.rfile.read(n)
            if len(data) != n:
                return self.error(400, "TRUNCATED")
            self.entry.update(bytes=len(data), markers=sorted(x.decode() for x in set(MARKER.findall(data))))
            if self.suspended():
                return
            entry = facility.store.put(key, data, if_absent=self.headers.get("If-None-Match") == "*")
            return self.reply(200, {"etag": entry["sha256"], "size": n})
        if self.command == "DELETE":
            if self.suspended():
                return
            return self.reply(204) if facility.store.remove(key) else self.error(404, "NOT_FOUND")
        head = self.command == "HEAD"
        span = None
        if "Range" in self.headers:
            match = re.fullmatch(r"bytes=([0-9]+)-([0-9]*)", self.headers["Range"])
            if not match:
                raise IndexError
            span = (int(match[1]), int(match[2]) if match[2] else None)
        if model_bucket:
            if key not in facility.model_files:
                raise FileNotFoundError
            file, size, digest = facility.model_files[key]
            first, last = (0, size-1) if span is None else (span[0], size-1 if span[1] is None else span[1])
            if span is not None and not 0 <= first <= last < size:
                raise IndexError
            data = b""
            if not head:
                with file.open("rb") as stream:
                    stream.seek(first)
                    data = stream.read(last-first+1)
        else:
            row, data = facility.store.get(key, head=head, span=span)
            size, digest = row["bytes"], row["sha256"]
            first, last = (0, size-1) if span is None else (span[0], size-1 if span[1] is None else span[1])
        headers = [("ETag", '"' + digest + '"'), ("Accept-Ranges", "bytes")]
        if span is not None:
            headers.append(("Content-Range", f"bytes {first}-{last}/{size}"))
        count = last-first+1
        self.entry["bytes"] = 0 if head else count
        return self.reply(206 if span else 200, data or b"", headers=headers, count=count)

    def do_GET(self):
        try:
            self.serve()
        except FileNotFoundError:
            self.error(404, "NOT_FOUND")
        except FileExistsError:
            self.error(412, "ALREADY_EXISTS")
        except IndexError:
            self.error(416, "INVALID_RANGE")
        except (ValueError, UnicodeError):
            self.error(400, "BAD_REQUEST")
        except (BrokenPipeError, ConnectionResetError):
            pass

    do_HEAD = do_PUT = do_DELETE = do_GET
