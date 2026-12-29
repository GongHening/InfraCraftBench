# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Client for the Tidewater metadata and chunk APIs."""
from __future__ import annotations

from dataclasses import dataclass
import http.client
import json
import urllib.parse
import uuid

from ._crc32c import crc32c

CHUNK_SIZE = 4 * 1024 * 1024
ATTEMPTS = 3


class TideError(Exception):
    def __init__(self, code: str, message: str = "", retryable: bool = False, definite: bool = True):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.retryable = retryable
        self.definite = definite


@dataclass
class PutResult:
    object_id: int
    version: int
    size: int


def _http(method, url, body=None, headers=None, timeout=5.0):
    parts = urllib.parse.urlsplit(url)
    conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=timeout)
    try:
        headers = dict(headers or {})
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        path = parts.path + ("?" + parts.query if parts.query else "")
        conn.request(method, path, body=body, headers=headers)
        response = conn.getresponse()
        data = response.read()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, data
    finally:
        conn.close()


class Client:
    """Each request gets `timeout_ms`; failed requests are retried up to three times."""

    def __init__(self, meta_urls, timeout_ms: int = 5000, max_layout_refreshes: int = 2):
        if not meta_urls:
            raise ValueError("at least one metadata URL is required")
        self.meta_urls = list(meta_urls)
        self.timeout = timeout_ms / 1000.0
        self.max_layout_refreshes = max_layout_refreshes
        # Objects are immutable, so a layout fetched once stays valid for the object's lifetime.
        self._layouts = {}

    # -- metadata ---------------------------------------------------------------------
    def _meta(self, method, path, body=None, headers=None):
        last = TideError("UNAVAILABLE", "no metadata member answered", True, False)
        for _ in range(ATTEMPTS):
            for base in self.meta_urls:
                try:
                    status, _, data = _http(method, base + path, body, headers, self.timeout)
                except (OSError, http.client.HTTPException) as exc:
                    last = TideError("UNAVAILABLE", str(exc), True, False)
                    continue
                try:
                    doc = json.loads(data) if data else {}
                except ValueError as exc:
                    raise TideError("PROTOCOL", f"metadata reply is not JSON: {exc}", False, False) from exc
                if status == 503:
                    last = TideError("UNAVAILABLE", doc.get("message", "not primary"), True, True)
                    continue
                if status >= 400:
                    raise TideError(doc.get("code", "PROTOCOL"), doc.get("message", ""),
                                    bool(doc.get("retryable", False)), bool(doc.get("definite", True)))
                return doc
        raise last

    @staticmethod
    def _key_path(key: str) -> str:
        return "/v1/keys/" + urllib.parse.quote(key, safe="")

    # -- writes -----------------------------------------------------------------------
    def put(self, key: str, data: bytes, upload_token: str | None = None) -> PutResult:
        token = upload_token or uuid.uuid4().hex
        plan = self._meta("POST", "/v1/uploads", {"key": key, "size": str(len(data)), "upload_token": token})
        sums = []
        for chunk in plan["chunks"]:
            index = int(chunk["index"])
            piece = data[index * CHUNK_SIZE:index * CHUNK_SIZE + int(chunk["length"])]
            crc = f"{crc32c(piece):08x}"
            headers = {"x-tide-crc32c": crc, "x-tide-object-size": str(len(data)),
                       "x-tide-replicas": ",".join(r["node"] for r in chunk["replicas"]),
                       "x-tide-upload-id": str(plan["upload_id"])}
            url = f"{chunk['replicas'][0]['url']}/v1/chunks/{plan['object_id']}/{index}"
            for _ in range(ATTEMPTS):
                try:
                    status, _, _ = _http("PUT", url, piece, headers, self.timeout)
                except (OSError, http.client.HTTPException):
                    continue
                if status in (200, 201):
                    break
            else:
                raise TideError("UNAVAILABLE", f"chunk {index} upload failed", True, False)
            sums.append({"index": index, "crc32c": crc})
        reply = self._meta("POST", f"/v1/uploads/{plan['upload_id']}/commit", {"chunks": sums})
        return PutResult(int(reply["object_id"]), int(reply["version"]), int(reply["size"]))

    def delete(self, key: str, request_token: str | None = None) -> int:
        headers = {"x-tide-request-token": request_token or uuid.uuid4().hex}
        return int(self._meta("DELETE", self._key_path(key), headers=headers)["version"])

    # -- reads ------------------------------------------------------------------------
    def stat(self, key: str) -> dict:
        return self._meta("GET", self._key_path(key))

    def get(self, key: str) -> bytes:
        view = self.stat(key)
        return self._read(view, 0, int(view["size"]))

    def get_range(self, key: str, offset: int, length: int) -> bytes:
        view = self.stat(key)
        size = int(view["size"])
        if offset < 0 or length < 0 or offset + length > size:
            raise TideError("INVALID_RANGE", "range outside the object", False, True)
        return self._read(view, offset, length)

    def _read(self, view, offset, length):
        view = self._layouts.setdefault(view["object_id"], view)
        out = bytearray()
        position = offset
        end = offset + length
        while position < end:
            index = position // CHUNK_SIZE
            within = position - index * CHUNK_SIZE
            chunk = view["chunks"][index]
            n = min(end - position, int(chunk["length"]) - within)
            out += self._read_chunk(view, chunk, within, n)
            position += n
        return bytes(out)

    def _read_chunk(self, view, chunk, within, n):
        object_id = view["object_id"]
        index = int(chunk["index"])
        for replica in chunk["replicas"]:
            url = f"{replica['url']}/v1/chunks/{object_id}/{index}?offset={within}&length={n}"
            try:
                status, headers, body = _http("GET", url, timeout=self.timeout)
            except (OSError, http.client.HTTPException):
                continue
            if status == 200 and headers.get("x-tide-crc32c") == f"{crc32c(body):08x}":
                return body
            if status == 404:
                raise TideError("NOT_FOUND", f"chunk {index} is missing", False, True)
        for stripe in view.get("stripes") or []:
            if int(stripe["index"]) != index // 6:
                continue
            for fragment in stripe["fragments"]:
                if int(fragment["frag_index"]) != index % 6:
                    continue
                url = f"{fragment['url']}/v1/fragments/{object_id}/{stripe['index']}/{index % 6}?offset={within}&length={n}"
                try:
                    status, _, body = _http("GET", url, timeout=self.timeout)
                except (OSError, http.client.HTTPException):
                    break
                if status == 200:
                    return body
        raise TideError("UNAVAILABLE", f"no source for chunk {index}", True, True)
