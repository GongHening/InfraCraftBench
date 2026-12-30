# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Service calls, request validation and wire formats shared by the Quarry processes."""
import base64
from contextlib import closing
import email.message
import hashlib
import hmac
from http.client import HTTPConnection, HTTPException
import json
import re
import select
import socket
import threading
import time
from urllib.parse import urlsplit

# What a broken connection or a truncated reply raises. The peer may have executed the request.
TRANSPORT = (OSError, HTTPException, ValueError)

COLLECTION, DOC_ID, LABEL = r"[a-z][a-z0-9-]{0,62}", r"[A-Za-z0-9._-]{1,128}", r"[a-z][a-z0-9_]{0,31}"
FIELDS = {"ingest": {"text", "labels"}, "delete": set(), "retrieve": {"query", "k", "filter", "view"},
          "answer": {"question", "k", "filter", "view", "template", "max_tokens", "temperature", "top_p", "seed",
                     "stream"}}


class Error(Exception):
    """An error of the public contract (errors.json), or one of INTERNAL, which only the services exchange."""

    INTERNAL = {"NOT_LEADER": "another coordinator leads", "BEHIND": "the replica has not applied enough of the log"}

    def __init__(self, code, definite=True, after=None):
        self.code, self.definite, self.after = code, definite, after
        super().__init__(code)


class Unreachable(OSError):
    """No connection was established, so the peer has not seen the request."""


def compact(data):
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def now_ms():
    return time.time_ns() // 1_000_000


class Names:
    """Addresses of service names, looked up in the background.

    The name of an isolated or stopped instance can take seconds to fail, so nobody waits for a lookup once a name is
    known. While an instance is replaced its name has two addresses, and the newer one comes first.
    """

    INTERVAL = .5

    def __init__(self):
        self.changed = threading.Condition()
        self.known = {}         # name -> (addresses, time of the last lookup)
        self.running = set()

    def addresses(self, name):
        """The known addresses. Only the first lookup of a name is waited for, a quarter of a second."""
        asked = time.monotonic()
        with self.changed:
            _, at = self.known.get(name, ((), None))
            if (at is None or asked - at >= self.INTERVAL) and name not in self.running:
                self.running.add(name)
                threading.Thread(target=self.look_up, args=(name,), daemon=True).start()
            if at is None:
                self.changed.wait_for(lambda: name in self.known, timeout=.25)
            return self.known.get(name, ((), None))[0]

    def look_up(self, name):
        try:
            rows = socket.getaddrinfo(name, None, socket.AF_INET, socket.SOCK_STREAM)
            found = list(dict.fromkeys(row[4][0] for row in rows))
        except OSError:
            found = None        # keep the last addresses: a wrong one only fails to connect
        with self.changed:
            last = self.known.get(name, ((), None))[0]
            if found is not None:
                last = [a for a in found if a not in last] + [a for a in last if a in found]
            self.known[name] = last, time.monotonic()
            self.running.discard(name)
            self.changed.notify_all()


NAMES = Names()


def connect(host, port, timeout):
    """Open a connection. A busy peer can drop a handshake, so short attempts are repeated."""
    deadline = time.monotonic() + timeout
    for attempt in range(3):
        conn = HTTPConnection(host, port, timeout=min(.10, max(.001, deadline - time.monotonic())))
        try:
            conn.connect()
        except OSError as error:
            conn.close()
            if attempt == 2 or time.monotonic() >= deadline:
                raise Unreachable(f"{host}:{port}: {error}") from error
            time.sleep(.005)
        else:
            conn.sock.settimeout(max(.001, deadline - time.monotonic()))
            return conn


def call(address, method, path, token, body=None, headers=None, timeout=10):
    """One request to a service outside Quarry. Returns the status, the lower-case headers and the body."""
    url = urlsplit(address if "://" in address else "http://" + address)
    fields = {"Authorization": "Bearer " + token, "Content-Type": "application/json", **(headers or {})}
    with closing(HTTPConnection(url.hostname, url.port or 80, timeout=timeout)) as conn:
        conn.request(method, url.path.rstrip("/") + path, body, fields)
        response = conn.getresponse()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()


def dial(service, timeout):
    """Connect to an instance of a service, given as name:port."""
    name, _, port = service.rpartition(":")
    failure = Unreachable(name + " has no address")
    for address in NAMES.addresses(name):
        try:
            return connect(address, int(port), timeout)
        except Unreachable as error:
            failure = error
    raise failure


def refusal(status, headers, raw):
    """The Error that a service reported."""
    try:
        error = json.loads(raw)["error"]
        return Error(error["code"], error["definite"], headers.get("Retry-After-Ms"))
    except (KeyError, TypeError):
        raise ValueError(f"HTTP {status} without a Quarry error") from None


def send(conn, action, token, payload):
    conn.request("POST", "/" + action, compact(payload), {"Authorization": "Bearer " + token})


def post(conn, action, token, payload):
    """Call an action of another Quarry service over a new connection and return its JSON result."""
    with closing(conn):
        send(conn, action, token, payload)
        response = conn.getresponse()
        raw = response.read()
        if response.status != 200:
            raise refusal(response.status, response.headers, raw)
        return json.loads(raw)


def internal(service, action, token, payload, timeout=10):
    return post(dial(service, timeout), action, token, payload)


def stream(conn, action, token, payload, until):
    """Call an action that replies with events, and yield each [kind, value] as it arrives.

    Raises DEADLINE_EXCEEDED at the monotonic time `until`. Every complete reply ends with an event that its receiver
    knows, so an early end of the connection is for the caller to notice."""
    with closing(conn):
        send(conn, action, token, payload)
        lines = arriving(conn, until)
        status = next(lines, b"").split()
        if len(status) < 2:
            raise ConnectionError("no reply")
        headers = email.message.Message()
        for line in lines:
            if not line.strip():
                break
            name, _, value = line.decode("latin-1").partition(":")
            headers[name] = value.strip()
        if status[1] != b"200":
            raise refusal(status[1].decode(), headers, b"".join(lines))
        for line in lines:
            kind, value = json.loads(line)
            if kind == "error":
                raise Error(value["code"], value["definite"])
            yield [kind, value]


def arriving(conn, until):
    """The lines received over a connection until the peer closes it."""
    poll, rest = select.poll(), b""
    poll.register(conn.sock, select.POLLIN)
    while True:
        while not poll.poll(1000 * max(0, min(.25, until - time.monotonic()))):
            if time.monotonic() >= until:
                raise Error("DEADLINE_EXCEEDED", False)
            try:
                # An isolated peer does not end its connections, but it does not accept new ones either.
                connect(conn.host, conn.port, min(.3, until - time.monotonic())).close()
            except Unreachable as error:
                raise ConnectionError("the peer is gone") from error
        data = conn.sock.recv(65536)
        if not data:
            break
        *lines, rest = (rest + data).split(b"\n")
        yield from lines
    if rest:
        yield rest


def continued(streams, last, again):
    """Yield the events of one answer up to the kind `last`, although the stream that delivers them can break.

    An answer depends only on its sources and its parameters. So the next stream executes it once more, its events up
    to the break are the ones that were passed on already, and those are left out. An Error whose code is in `again`
    also moves on to the next stream. An Error that ends the answer is definite only if no stream had an effect."""
    passed, definite = [], True
    for events in streams:
        try:
            for number, event in enumerate(events):
                if number == len(passed):
                    passed.append(event)
                    yield event
                elif event != passed[number]:
                    raise Error("UNAVAILABLE", False)       # the sources have changed: this is another answer
                if event[0] == last:
                    return
            definite = False
        except Error as error:
            definite = definite and error.definite
            if error.code not in again:
                raise Error(error.code, definite, error.after) from None
        except Unreachable:
            pass
        except TRANSPORT:
            definite = False
    raise Error("UNAVAILABLE", definite)


def chunks(data, maximum, overlap):
    start, size = 0, len(data)
    while start < size:
        end = min(start + maximum, size)
        if end < size:
            low = start + maximum // 2
            # Search rightmost eligible END within the range, respecting separator priority.
            pair = data.rfind(b"\n\n", low - 1, end)
            if pair >= 0:
                end = pair + 2
            else:
                sentence = [data.rfind(bytes((mark, space)), low - 1, end) for mark in b".!?" for space in b" \n"]
                if max(sentence) >= 0:
                    end = max(sentence) + 2
                else:
                    space = max(data.rfind(bytes((c,)), low, end) for c in b" \r\n\t")
                    if space >= 0:
                        end = space + 1
                    else:
                        while data[end] & 0xC0 == 0x80:
                            end -= 1
        yield start, end
        if end == size:
            break
        start = max(start + 1, end - overlap)
        while start < end and data[start] & 0xC0 == 0x80:
            start += 1


def describe(doc, chunk):
    raw = doc["text"].encode("utf-8")
    spans = chunks(raw, chunk["max_bytes"], chunk["overlap_bytes"])
    return [{"chunk_id": f"{doc['doc_id']}~{doc['version']}~{i}", "ordinal": i, "start": a, "end": b}
            for i, (a, b) in enumerate(spans)]


def matches(collection, doc_id, labels, condition):
    return (("collections" not in condition or collection in condition["collections"]) and
            doc_id.startswith(condition.get("doc_id_prefix", "")) and
            all(labels.get(k) in (v if isinstance(v, list) else [v]) for k, v in condition.get("labels", {}).items()))


def shard_for(tenant, collection, doc_id, count):
    name = "\0".join((tenant, collection, doc_id)).encode()
    return int.from_bytes(hashlib.blake2b(name, digest_size=8).digest(), "big") % count


def session_token(secret, tenant, version, binary_version):
    value = compact([tenant, version])
    prefix = f"s{binary_version}."
    signature = hmac.digest(secret.encode(), prefix.encode() + value, "sha256")
    return prefix + base64.urlsafe_b64encode(value + signature).rstrip(b"=").decode()


def session_version(secret, tenant, token):
    if token is None:
        return 0
    if not re.fullmatch(r"s[12]\.[A-Za-z0-9_-]{1,1021}", token):
        raise Error("INVALID_SESSION")
    body = token[3:].encode()
    try:
        raw = base64.urlsafe_b64decode(body + b"=" * (-len(body) % 4))
        value, signature = raw[:-32], raw[-32:]
        if not hmac.compare_digest(signature, hmac.digest(secret.encode(), token[:3].encode() + value, "sha256")):
            raise ValueError
        owner, version = json.loads(value)
        if owner != tenant or type(version) is not int or not 0 <= version < 2**64:
            raise ValueError
        if session_token(secret, tenant, version, int(token[1])) != token:
            raise ValueError
    except (ValueError, TypeError, UnicodeError):
        raise Error("INVALID_SESSION") from None
    return version


def required(condition):
    if not condition:
        raise Error("BAD_REQUEST")


def is_match(pattern, value):
    return type(value) is str and re.fullmatch(pattern, value) is not None


def utf8_size(text):
    """The length of a string in UTF-8, or 0 if it has none: a JSON escape can stand for half a surrogate pair."""
    try:
        return len(text.encode())
    except UnicodeEncodeError:
        return 0


def check_body(action, body, config):
    """Refuse the body of a request that does not have the form of api.md."""
    required(type(body) is dict and not body.keys() - FIELDS[action])
    if action == "ingest":
        check_document(body, config)
    elif action in ("retrieve", "answer"):
        check_query(action, body, config)


def check_document(body, config):
    text, labels = body.get("text"), body.get("labels", {})
    required(type(text) is str)
    if not utf8_size(text):
        raise Error("INVALID_TEXT")
    if utf8_size(text) > config["ingest"]["max_document_bytes"]:
        raise Error("PAYLOAD_TOO_LARGE")
    required(type(labels) is dict and len(labels) <= 16 and
             all(is_match(LABEL, key) and type(value) is str and 1 <= utf8_size(value) <= 64
                 for key, value in labels.items()))


def check_query(action, body, config):
    if not is_match(r"new|[A-Za-z0-9_-]{32,128}", body.get("view", "new")):
        raise Error("INVALID_VIEW")
    text, highest = ("question", 8) if action == "answer" else ("query", config["retrieval"]["max_k"])
    required(type(body.get(text)) is str and 1 <= utf8_size(body[text]) <= 4096)
    required(type(body.get("k", 1)) is int and 1 <= body.get("k", 1) <= highest)
    check_filter(body.get("filter", {}))
    if action == "answer":
        limit, seed = body.get("max_tokens", 1), body.get("seed", "0")
        temperature, top_p = body.get("temperature", 0), body.get("top_p", 1)
        required(type(limit) is int and 1 <= limit <= config["generation"]["max_tokens_limit"])
        required(is_match(r"-?(0|[1-9][0-9]{0,18})", seed) and -2**63 <= int(seed) < 2**63)
        required(type(temperature) in (int, float) and 0 <= temperature <= 2)
        required(type(top_p) in (int, float) and 0 < top_p <= 1)
        required(body.get("template", "rag-v1") in ("rag-v1", "rag-v2") and type(body.get("stream", False)) is bool)


def check_filter(condition):
    required(type(condition) is dict and not condition.keys() - {"collections", "labels", "doc_id_prefix"})
    if "collections" in condition:
        names = condition["collections"]
        required(type(names) is list and 1 <= len(names) <= 8 and all(is_match(COLLECTION, name) for name in names))
    if "doc_id_prefix" in condition:
        required(is_match(DOC_ID, condition["doc_id_prefix"]))
    if "labels" in condition:
        labels = condition["labels"]
        required(type(labels) is dict and 1 <= len(labels) <= 16)
        for key, value in labels.items():
            allowed = value if type(value) is list else [value]
            required(is_match(LABEL, key) and 1 <= len(allowed) <= 16 and
                     all(type(item) is str and 1 <= utf8_size(item) <= 64 for item in allowed))
