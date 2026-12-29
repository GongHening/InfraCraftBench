# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Tidewater client with one deadline and immutable object identity per operation."""
from dataclasses import dataclass
import http.client
import json
import socket
import threading
import time
import urllib.parse
import uuid

from ._crc32c import crc32c

CHUNK_SIZE = 4 << 20
ATTEMPTS = 3


class TideError(Exception):
    def __init__(self, code, message="", retryable=False, definite=True):
        super().__init__(f"{code}: {message}")
        self.code, self.retryable, self.definite = code, retryable, definite


@dataclass
class PutResult:
    object_id: int
    version: int
    size: int


class Call:
    def __init__(self, timeout, read):
        self.end = time.monotonic() + timeout
        self.read = read

    def remaining(self):
        delay = self.end - time.monotonic()
        if delay <= 0:
            raise TideError("TIMEOUT", "operation deadline elapsed", True, self.read)
        return delay

    def request(self, method, url, body=None, headers=None):
        target = urllib.parse.urlsplit(url)
        conn = http.client.HTTPConnection(target.hostname, target.port, timeout=self.remaining())
        timer = None
        try:
            conn.connect()
            sock = conn.sock

            def interrupt():
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

            timer = threading.Timer(self.remaining(), interrupt)
            timer.daemon = True
            timer.start()
            headers = dict(headers or {})
            if isinstance(body, dict):
                body = json.dumps(body).encode()
                headers["Content-Type"] = "application/json"
            conn.request(method, target.path + ("?" + target.query if target.query else ""), body, headers)
            with conn.getresponse() as response:
                raw = response.read()
                self.remaining()
                return response.status, {k.lower(): v for k, v in response.getheaders()}, raw
        except (OSError, http.client.HTTPException):
            self.remaining()
            return 0, {}, b""
        finally:
            if timer:
                timer.cancel()
            conn.close()


def server_error(raw):
    try:
        doc = json.loads(raw)
        return TideError(doc["code"], doc.get("message", ""), doc["retryable"], doc["definite"])
    except (ValueError, KeyError, TypeError):
        return TideError("PROTOCOL", "malformed error body", False, False)


class Client:
    def __init__(self, meta_urls, timeout_ms=30000, max_layout_refreshes=2):
        urls = list(meta_urls)
        if (not urls or timeout_ms <= 0 or max_layout_refreshes < 0 or
                any(urllib.parse.urlsplit(url).scheme != "http" or not urllib.parse.urlsplit(url).hostname for url in urls)):
            raise ValueError("invalid connection configuration")
        self.meta_urls = [url.rstrip("/") for url in urls]
        self.timeout = timeout_ms / 1000
        self.max_layout_refreshes = max_layout_refreshes

    def _meta(self, call, method, path, body=None, headers=None):
        last = TideError("UNAVAILABLE", "no metadata member answered", True, call.read)
        hint = None
        for attempt in range(ATTEMPTS):
            base = hint or self.meta_urls[attempt % len(self.meta_urls)]
            hint = None
            status, received, raw = call.request(method, base + path, body, headers)
            if not status:
                continue
            if 200 <= status < 300:
                try:
                    return json.loads(raw)
                except ValueError as exc:
                    raise TideError("PROTOCOL", "malformed metadata response", False, False) from exc
            last = server_error(raw)
            if last.code == "NOT_PRIMARY":
                hint = received.get("x-tide-primary")
            elif not (last.code == "UNAVAILABLE" and last.definite or method != "GET" and status in (502, 503)):
                raise last
        if last.code == "NOT_PRIMARY" or (method == "POST" and path.endswith("/commit")):
            raise TideError("UNAVAILABLE", "metadata operation unresolved", True, call.read)
        raise last

    @staticmethod
    def _key_path(key):
        return "/v1/keys/" + urllib.parse.quote(key, safe="")

    def put(self, key, data, upload_token=None):
        call = Call(self.timeout, False)
        plan = self._meta(call, "POST", "/v1/uploads",
                          {"key": key, "size": str(len(data)), "upload_token": upload_token or uuid.uuid4().hex})
        if plan.get("committed"):
            return PutResult(int(plan["object_id"]), int(plan["version"]), int(plan["size"]))
        sums = []
        for chunk in plan["chunks"]:
            i = int(chunk["index"])
            piece = data[i * CHUNK_SIZE:i * CHUNK_SIZE + int(chunk["length"])]
            crc = f"{crc32c(piece):08x}"
            replicas = chunk["replicas"]
            headers = {"x-tide-crc32c": crc, "x-tide-object-size": str(len(data)),
                       "x-tide-replicas": ",".join(r["node"] for r in replicas),
                       "x-tide-upload-id": str(plan["upload_id"])}
            url = f"{replicas[0]['url']}/v1/chunks/{plan['object_id']}/{i}"
            for _ in range(ATTEMPTS):
                status, _, raw = call.request("PUT", url, piece, headers)
                if status in (200, 201):
                    break
                if status not in (0, 502, 503):
                    raise server_error(raw)
            else:
                raise TideError("UNAVAILABLE", "chunk upload unresolved", True, False)
            sums.append({"index": i, "crc32c": crc})
        result = self._meta(call, "POST", f"/v1/uploads/{plan['upload_id']}/commit", {"chunks": sums})
        return PutResult(int(result["object_id"]), int(result["version"]), int(result["size"]))

    def delete(self, key, request_token=None):
        reply = self._meta(Call(self.timeout, False), "DELETE", self._key_path(key),
                           headers={"x-tide-request-token": request_token or uuid.uuid4().hex})
        return int(reply["version"])

    def stat(self, key):
        return self._meta(Call(self.timeout, True), "GET", self._key_path(key))

    def get(self, key):
        return self.read_with_view(key)[1]

    def get_range(self, key, offset, length):
        return self.read_with_view(key, offset, length)[1]

    def read_with_view(self, key, offset=0, length=None):
        call = Call(self.timeout, True)
        view = self._meta(call, "GET", self._key_path(key))
        original = view
        size = int(view["size"])
        if length is None:
            length = size
        if offset < 0 or length < 0 or offset > size or (offset == size and length > 0):
            raise TideError("INVALID_RANGE")
        end = min(offset + length, size)
        refreshes = 0
        data = bytearray()
        while offset < end:
            index, within = divmod(offset, CHUNK_SIZE)
            n = min(end - offset, int(view["chunks"][index]["length"]) - within)
            if n <= 0:
                raise TideError("PROTOCOL", "invalid chunk length")
            for method, url, body in self._sources(view, index, within, n):
                status, headers, raw = call.request(method, url, body)
                if status == 410 and refreshes < self.max_layout_refreshes:
                    refreshes += 1
                    view = self._meta(call, "GET", f"/v1/objects/{original['object_id']}/layout")
                    if str(view["object_id"]) != str(original["object_id"]):
                        raise TideError("PROTOCOL", "layout identity changed")
                    break
                if status == 200 and len(raw) == n and headers.get("x-tide-crc32c") == f"{crc32c(raw):08x}":
                    data.extend(raw)
                    offset += n
                    break
            else:
                raise TideError("DATA_UNAVAILABLE", "no verified chunk source", True, True)
        call.remaining()
        return original, bytes(data)

    @staticmethod
    def _sources(view, index, within, n):
        chunk = view["chunks"][index]
        object_id = str(view["object_id"])
        query = f"offset={within}&length={n}"
        if chunk["replicas"]:
            for replica in chunk["replicas"]:
                yield "GET", f"{replica['url']}/v1/chunks/{object_id}/{index}?{query}", None
            return
        stripe_index, pos = divmod(index, 6)
        stripe = next((s for s in view["stripes"] if int(s["index"]) == stripe_index), None)
        if stripe is None:
            return
        holders = sorted(stripe["fragments"], key=lambda f: int(f["frag_index"]))
        gen = int(stripe["generation"])
        for holder in holders:
            if int(holder["frag_index"]) == pos:
                yield "GET", f"{holder['url']}/v1/fragments/{object_id}/{stripe_index}/{pos}?generation={gen}&{query}", None
        lengths = [str(c["length"]) for c in view["chunks"][stripe_index * 6:stripe_index * 6 + 6]]
        request = {"object_id": object_id, "stripe": stripe_index, "generation": gen, "frag_index": pos,
                   "offset": str(within), "length": str(n), "chunk_crc32c": chunk["crc32c"], "object_size": str(view["size"]),
                   "data_count": len(lengths), "parity_length": lengths[0], "data_lengths": lengths, "sources": holders}
        for holder in [f for f in holders if int(f["frag_index"]) != pos][:2]:
            yield "POST", holder["url"] + "/v1/reconstruct", request
