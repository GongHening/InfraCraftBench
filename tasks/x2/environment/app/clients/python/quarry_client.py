# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Thin raw HTTP client for the Quarry public API (task/interfaces/api.md).

This client sends exactly one HTTP request per call. It does not retry, does not keep a session
token, does not generate idempotency keys and does not interpret 64-bit values beyond keeping the
decimal strings of the wire format. The SDK (task/interfaces/sdk.md) is built on top of it.

    c = RawClient("http://10.0.0.1:30080", api_key)
    r = c.put_document("kb", "d-01-000001", "Some text", {"tier": "gold"})
    r.status, r.json()
    for event, data in c.answer_stream("What is plun?"):
        ...
Python 3.11 standard library only.
"""
from __future__ import annotations

import http.client
import json
import urllib.parse

USER_AGENT = "quarry-raw-python/0.1"


class Response:
    """One HTTP response: status, lower-case headers and the raw body bytes."""

    def __init__(self, status, headers, body):
        self.status = status
        self.headers = headers
        self.body = body

    def json(self):
        return json.loads(self.body.decode("utf-8")) if self.body else None

    @property
    def ok(self):
        return 200 <= self.status < 300

    @property
    def error(self):
        """The error object of an error response, or None."""
        if self.ok:
            return None
        try:
            value = self.json()
        except (ValueError, UnicodeDecodeError):
            return None
        if isinstance(value, dict) and isinstance(value.get("error"), dict):
            return value["error"]
        return None

    def header(self, name, default=None):
        return self.headers.get(name.lower(), default)


class TransportError(Exception):
    """No complete response head was received (connection refused, reset, timeout)."""


def _split(base_url):
    parsed = urllib.parse.urlsplit(base_url)
    if parsed.scheme != "http" or not parsed.hostname:
        raise ValueError("base_url must be http://host:port")
    return parsed.hostname, parsed.port or 80


def encode(value):
    """Canonical request body: sorted keys, no spaces, ASCII with JSON escapes."""
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode("ascii")


class RawClient:
    def __init__(self, base_url, token, timeout_s=10.0):
        self.host, self.port = _split(base_url)
        self.token = token
        self.timeout_s = timeout_s

    # -- transport ---------------------------------------------------------------------------
    def _connect(self):
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_s)

    def _headers(self, extra, body):
        headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
        if self.token is not None:
            headers["Authorization"] = "Bearer " + self.token
        if body is not None:
            headers["Content-Type"] = "application/json"
        headers.update(extra or {})
        return headers

    def request(self, method, path, body=None, headers=None):
        """Sends one request. body is bytes or a JSON-serializable value."""
        if body is not None and not isinstance(body, (bytes, bytearray)):
            body = encode(body)
        connection = self._connect()
        try:
            try:
                connection.request(method, path, body=body, headers=self._headers(headers, body))
                response = connection.getresponse()
            except (OSError, http.client.HTTPException) as exc:
                raise TransportError(str(exc)) from exc
            data = response.read()
            return Response(response.status, {k.lower(): v for k, v in response.getheaders()}, data)
        finally:
            connection.close()

    def stream(self, method, path, body=None, headers=None):
        """Sends one request and yields (event, data) pairs of a text/event-stream response.
        Yields ("http", Response) first; the Response body is empty for a 200 stream."""
        if body is not None and not isinstance(body, (bytes, bytearray)):
            body = encode(body)
        connection = self._connect()
        try:
            try:
                connection.request(method, path, body=body, headers=self._headers(headers, body))
                response = connection.getresponse()
            except (OSError, http.client.HTTPException) as exc:
                raise TransportError(str(exc)) from exc
            head = {k.lower(): v for k, v in response.getheaders()}
            if response.status != 200 or not head.get("content-type", "").startswith("text/event-stream"):
                yield "http", Response(response.status, head, response.read())
                return
            yield "http", Response(response.status, head, b"")
            event, data = "message", []
            while True:
                line = response.readline()
                if not line:
                    break
                line = line.rstrip(b"\r\n").decode("utf-8")
                if not line:
                    if data:
                        yield event, json.loads("\n".join(data))
                    event, data = "message", []
                elif line.startswith("event:"):
                    event = line[6:].strip()
                elif line.startswith("data:"):
                    data.append(line[5:].lstrip(" "))
        finally:
            connection.close()

    # -- documents ---------------------------------------------------------------------------
    @staticmethod
    def _document_path(collection, doc_id):
        return "/v1/collections/%s/documents/%s" % (urllib.parse.quote(collection, safe=""),
                                                    urllib.parse.quote(doc_id, safe=""))

    def put_document(self, collection, doc_id, text, labels=None, headers=None):
        body = {"text": text}
        if labels:
            body["labels"] = labels
        return self.request("PUT", self._document_path(collection, doc_id), body, headers)

    def delete_document(self, collection, doc_id, headers=None):
        return self.request("DELETE", self._document_path(collection, doc_id), None, headers)

    def get_document(self, collection, doc_id, headers=None):
        return self.request("GET", self._document_path(collection, doc_id), None, headers)

    def get_chunk(self, collection, chunk_id, include_vector=False, headers=None):
        path = "/v1/collections/%s/chunks/%s" % (urllib.parse.quote(collection, safe=""),
                                                 urllib.parse.quote(chunk_id, safe=""))
        if include_vector:
            path += "?include=vector"
        return self.request("GET", path, None, headers)

    # -- retrieval and answers ---------------------------------------------------------------
    def retrieve(self, query, k=None, filter=None, headers=None, view=None):
        body = {"query": query}
        if view is not None:
            body["view"] = view
        if k is not None:
            body["k"] = k
        if filter is not None:
            body["filter"] = filter
        return self.request("POST", "/v1/retrieve", body, headers)

    @staticmethod
    def _answer_body(question, k, filter, template, max_tokens, seed, temperature, top_p, stream):
        body = {"question": question, "stream": stream}
        for name, value in (("k", k), ("filter", filter), ("template", template), ("max_tokens", max_tokens),
                            ("temperature", temperature), ("top_p", top_p)):
            if value is not None:
                body[name] = value
        if seed is not None:
            body["seed"] = str(seed)
        return body

    def answer(self, question, k=None, filter=None, template=None, max_tokens=None, seed=None,
               temperature=None, top_p=None, headers=None, view=None):
        body = self._answer_body(question, k, filter, template, max_tokens, seed, temperature, top_p, False)
        if view is not None:
            body["view"] = view
        return self.request("POST", "/v1/answer", body, headers)

    def answer_stream(self, question, k=None, filter=None, template=None, max_tokens=None, seed=None,
                      temperature=None, top_p=None, headers=None, view=None):
        body = self._answer_body(question, k, filter, template, max_tokens, seed, temperature, top_p, True)
        if view is not None:
            body["view"] = view
        return self.stream("POST", "/v1/answer", body, headers)

    def usage(self, from_s, to_s, headers=None):
        return self.request("GET", "/v1/usage?from=%d&to=%d" % (from_s, to_s), None, headers)

    # -- operator and health -----------------------------------------------------------------
    def admin(self, method, path, body=None):
        return self.request(method, path, body)

    def ready(self):
        return self.request("GET", "/readyz")


def load_endpoints(path):
    with open(path, "r", encoding="utf-8") as stream:
        endpoints = json.load(stream)
    if endpoints.get("schema") != "quarry-endpoints-v1":
        raise ValueError("not a quarry-endpoints-v1 file")
    return endpoints


def url(host_port):
    return "http://" + host_port
