"""Evaluator-owned protocol client (meta-api.md, chunk-api.md). Never imports submission code."""
from __future__ import annotations

import http.client
import json
import secrets
import time
import urllib.parse

import codec
from common import CHUNK, Missing, Violation, require, u64


class ObservationTimeout(Missing):
    """The evaluator could not observe a terminal response before its watchdog."""


class Reply:
    def __init__(self, status, headers, body):
        self.status = status
        self.headers = headers
        self.body = body

    def json(self):
        try:
            return json.loads(self.body) if self.body else {}
        except ValueError as exc:
            raise Violation(f"reply is not JSON (HTTP {self.status}): {self.body[:200]!r}") from exc


def request(method, url, body=None, headers=None, timeout=30.0):
    """One HTTP exchange; transport failures raise OSError."""
    parts = urllib.parse.urlsplit(url)
    connection = http.client.HTTPConnection(parts.hostname, parts.port, timeout=timeout)
    try:
        headers = dict(headers or {})
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        target = parts.path + ("?" + parts.query if parts.query else "")
        connection.request(method, target, body=body, headers=headers)
        response = connection.getresponse()
        data = response.read()
        return Reply(response.status, {k.lower(): v for k, v in response.getheaders()}, data)
    except TimeoutError as exc:
        raise ObservationTimeout(f"HTTP watchdog for {method} {url}") from exc
    except http.client.HTTPException as exc:
        raise OSError(f"HTTP protocol error from {url}: {exc}") from exc
    finally:
        connection.close()


def quote_key(key):
    return urllib.parse.quote(key.encode("utf-8"), safe="-._~")


def token():
    return secrets.token_hex(16)


def put_chunk(plan, chunk, piece, crc, object_size):
    """Send one planned chunk to its first replica, which forwards it to the others (chunk-api.md section 2.1)."""
    replicas = chunk["replicas"]
    headers = {"x-tide-crc32c": crc, "x-tide-object-size": str(object_size),
               "x-tide-replicas": ",".join(r["node"] for r in replicas), "x-tide-upload-id": str(plan["upload_id"])}
    return request("PUT", f"{replicas[0]['url']}/v1/chunks/{plan['object_id']}/{int(chunk['index'])}", piece, headers, 60)


class Cluster:
    """Talks to whichever metadata member is primary.

    `patience` is how long a request that was refused with 503 is repeated, as a client does. Every
    mutation carries the identity that makes the repetition safe.
    """

    def __init__(self, endpoints, patience=0.0):
        self.endpoints = endpoints
        self.meta_urls = list(endpoints["meta"])
        self.chunk = endpoints["chunk"]
        self.patience = patience

    def primary(self, deadline_s=20.0):
        end = time.monotonic() + deadline_s
        while True:
            for url in self.meta_urls:
                try:
                    reply = request("GET", url + "/admin/v1/cluster", timeout=3)
                except (OSError, ObservationTimeout):
                    continue
                if reply.status == 200 and reply.json().get("role") == "primary":
                    return url
            if time.monotonic() > end:
                raise ObservationTimeout("no metadata member reports role primary")
            time.sleep(0.5)

    def meta(self, method, path, body=None, headers=None, expect=(200,), timeout=30.0):
        reply = request(method, self.primary() + path, body, headers, timeout)
        if reply.status == 503 and reply.json().get("code") == "NOT_PRIMARY":
            reply = request(method, self.primary() + path, body, headers, timeout)
        end = time.monotonic() + self.patience
        while reply.status == 503 and time.monotonic() < end:
            time.sleep(0.5)
            reply = request(method, self.primary() + path, body, headers, timeout)
        if expect is not None:
            require(reply.status in expect, f"{method} {path}: HTTP {reply.status} {reply.body[:300]!r}")
        return reply

    # -- client contract ------------------------------------------------------------
    def begin(self, key, size, upload_token, expect=(200,)):
        body = {"key": key, "size": str(size), "upload_token": upload_token}
        return self.meta("POST", "/v1/uploads", body, expect=expect)

    @staticmethod
    def store_chunks(plan, data):
        """Upload every chunk of a plan and return the list of the commit."""
        require(plan.get("chunk_size") in ("4194304", 4194304), "chunk_size must be 4194304")
        sums = []
        for chunk in plan["chunks"]:
            index = int(chunk["index"])
            piece = data[index * CHUNK:(index + 1) * CHUNK]
            require(int(chunk["length"]) == len(piece), f"chunk {index} planned with wrong length")
            replicas = chunk["replicas"]
            require(len(replicas) == 3 and len({r["node"] for r in replicas}) == 3, "upload plan needs three distinct replicas")
            crc = f"{codec.crc32c(piece):08x}"
            reply = put_chunk(plan, chunk, piece, crc, len(data))
            require(reply.status in (200, 201), f"chunk upload {index}: HTTP {reply.status} {reply.body[:200]!r}")
            sums.append({"index": index, "crc32c": crc})
        return sums

    def commit(self, upload_id, sums, expect=(200,)):
        return self.meta("POST", f"/v1/uploads/{upload_id}/commit", {"chunks": sums}, expect=expect)

    def put(self, key, data, upload_token=None, *, on_begin_timeout=None):
        upload_token = upload_token or token()
        try:
            plan = self.begin(key, len(data), upload_token).json()
        except ObservationTimeout as exc:
            if on_begin_timeout is None:
                raise
            # One idempotent retry of begin only. Never replay a chunk or
            # commit, or turn an explicit error response into an observation gap.
            on_begin_timeout(exc)
            plan = self.begin(key, len(data), upload_token).json()
        sums = self.store_chunks(plan, data)
        commit_started = time.monotonic()
        commit = self.commit(plan["upload_id"], sums).json()
        commit_finished = time.monotonic()
        return {"object_id": u64(str(commit["object_id"]), "object_id"), "version": u64(str(commit["version"]), "version"),
                "commit_started": commit_started, "commit_finished": commit_finished,
                "upload_id": str(plan["upload_id"]), "token": upload_token, "plan": plan, "commit": commit, "sums": sums}

    def view(self, key):
        return self.meta("GET", "/v1/keys/" + quote_key(key), expect=None)

    def object_view(self, object_id, admin=False):
        prefix = "/admin/v1/objects/" if admin else "/v1/objects/"
        return self.meta("GET", f"{prefix}{object_id}/layout", expect=None)

    def delete(self, key, request_token=None):
        headers = {"x-tide-request-token": request_token or token()}
        return self.meta("DELETE", "/v1/keys/" + quote_key(key), headers=headers).json()

    def force_migrate(self, object_id, expect=(202,)):
        return self.meta("POST", f"/admin/v1/objects/{object_id}/migrate", {"force_cold": True}, expect=expect)

    def rollback(self, object_id, expect=(202,)):
        return self.meta("POST", f"/admin/v1/objects/{object_id}/rollback", {}, expect=expect)

    def set_migration(self, state):
        return self.meta("POST", "/admin/v1/migration", {"state": state}).json()

    def wait_state(self, object_id, states, timeout_s):
        end = time.monotonic() + timeout_s
        seen = []
        while time.monotonic() < end:
            reply = self.object_view(object_id, admin=True)
            if reply.status == 200:
                state = reply.json().get("state")
                if not seen or seen[-1] != state:
                    seen.append(state)
                if state in states:
                    return reply.json(), seen
            time.sleep(0.5)
        raise ObservationTimeout(f"watchdog awaiting {object_id} in {states} (observed {seen})")

    # -- data plane -------------------------------------------------------------------
    @staticmethod
    def get_replica(url, object_id, index, offset, length):
        return request("GET", f"{url}/v1/chunks/{object_id}/{index}?offset={offset}&length={length}", timeout=30)

    @staticmethod
    def get_fragment(url, object_id, stripe, frag, generation, offset, length):
        return request("GET", f"{url}/v1/fragments/{object_id}/{stripe}/{frag}?generation={generation}"
                              f"&offset={offset}&length={length}", timeout=30)

    @staticmethod
    def reconstruct(url, view, stripe, frag_index, offset, length):
        size = int(view["size"])
        chunks = view["chunks"]
        stripe_view = next(s for s in view["stripes"] if int(s["index"]) == stripe)
        lengths = [str(int(c["length"])) for c in chunks[6 * stripe:6 * stripe + 6]]
        body = {"object_id": str(view["object_id"]), "stripe": stripe, "generation": int(stripe_view["generation"]),
                "frag_index": frag_index, "offset": str(offset), "length": str(length),
                "chunk_crc32c": chunks[6 * stripe + frag_index]["crc32c"], "object_size": str(size),
                "data_count": len(lengths), "parity_length": lengths[0], "data_lengths": lengths,
                "sources": [{"frag_index": int(f["frag_index"]), "node": f["node"], "url": f["url"]}
                            for f in stripe_view["fragments"]]}
        return request("POST", f"{url}/v1/reconstruct", body, timeout=60)

    def read_range(self, view, offset, length, down=()):
        """Read via any live source following the card's read rules; returns bytes or raises."""
        size = int(view["size"])
        end = min(size, offset + length)
        out = bytearray()
        position = offset
        while position < end:
            index = position // CHUNK
            within = position - index * CHUNK
            chunk = view["chunks"][index]
            n = min(end - position, int(chunk["length"]) - within)
            out += self._read_chunk(view, index, within, n, down)
            position += n
        return bytes(out)

    def _read_chunk(self, view, index, within, n, down):
        object_id = view["object_id"]
        errors = []
        for replica in view["chunks"][index]["replicas"]:
            if replica["node"] in down:
                continue
            try:
                reply = self.get_replica(replica["url"], object_id, index, within, n)
            except OSError as exc:
                errors.append(str(exc))
                continue
            if reply.status == 200 and reply.headers.get("x-tide-crc32c") == f"{codec.crc32c(reply.body):08x}":
                return reply.body
            errors.append(f"replica {replica['node']}: {reply.status}")
        stripe_index, position = divmod(index, 6)
        stripe = next((s for s in view.get("stripes") or [] if int(s["index"]) == stripe_index), None)
        if stripe is None:
            raise Missing(f"no readable source for chunk {index}: {errors}")
        holders = {int(f["frag_index"]): f for f in stripe["fragments"]}
        if position in holders and holders[position]["node"] not in down:
            try:
                reply = self.get_fragment(holders[position]["url"], object_id, stripe_index, position,
                                          stripe["generation"], within, n)
                if reply.status == 200 and reply.headers.get("x-tide-crc32c") == f"{codec.crc32c(reply.body):08x}":
                    return reply.body
                errors.append(f"fragment {position}: {reply.status}")
            except OSError as exc:
                errors.append(str(exc))
        for frag, holder in sorted(holders.items()):
            if frag == position or holder["node"] in down:
                continue
            try:
                reply = self.reconstruct(holder["url"], view, stripe_index, position, within, n)
            except OSError as exc:
                errors.append(str(exc))
                continue
            if reply.status == 200:
                return reply.body
            errors.append(f"reconstruct via {holder['node']}: {reply.status}")
        raise Violation(f"chunk {index} unreadable: {errors}")
