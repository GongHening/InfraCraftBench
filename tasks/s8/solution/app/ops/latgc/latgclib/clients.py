# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Clients for the latmeta admin API (HTTP/JSON) and chunkd (LCP/1)."""
import json
import socket
import struct
import urllib.error
import urllib.parse
import urllib.request

SHARDS = 4

LCP_READ = 0x03
LCP_STAT = 0x04
LCP_LIST = 0x05
LCP_DELETE = 0x06
LCP_INSPECT = 0x07
LCP_OK = 0
LCP_NOT_FOUND = 1


class AdminError(Exception):
    pass


class MetaAdmin:
    def __init__(self, endpoints, timeout=10.0):
        self.endpoints = list(endpoints)
        self.timeout = timeout

    def _request(self, path, params, method="GET"):
        query = urllib.parse.urlencode(params)
        last = None
        for base in self.endpoints:
            request = urllib.request.Request(f"{base}{path}?{query}", method=method, data=b"" if method == "POST" else None)
            try:
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    return response.status, json.load(response)
            except urllib.error.HTTPError as exc:
                if exc.code in (400, 409):
                    return exc.code, json.load(exc)
                last = exc
            except (OSError, ValueError) as exc:
                last = exc
        raise AdminError(f"no metadata server answered {path}: {last}")

    def scan(self, shard, prefix, after="", limit=1024):
        status, body = self._request("/admin/v1/scan", {"shard": shard, "prefix": prefix, "after": after, "limit": limit})
        if status != 200:
            raise AdminError(f"scan failed: {body}")
        return body["items"], body["more"]

    def scan_all(self, shard, prefix):
        after = ""
        while True:
            items, more = self.scan(shard, prefix, after)
            for item in items:
                yield item
                after = item["key"]
            if not more or not items:
                return

    def delete(self, shard, key, version):
        status, _ = self._request("/admin/v1/delete", {"shard": shard, "key": key, "version": version}, method="POST")
        return status == 200


class ChunkAdmin:
    def __init__(self, node, addr, timeout=10.0):
        self.node = node
        host, port = addr.rsplit(":", 1)
        self.address = (host, int(port))
        self.timeout = timeout

    def _call(self, op, body):
        with socket.create_connection(self.address, timeout=self.timeout) as sock:
            frame = struct.pack(">BQ", op, 1) + body
            sock.sendall(struct.pack(">I", len(frame)) + frame)
            header = self._read(sock, 4)
            payload = self._read(sock, struct.unpack(">I", header)[0])
        if len(payload) < 10 or payload[0] != (op | 0x80):
            raise AdminError(f"{self.node}: malformed reply")
        return payload[9], payload[10:]

    @staticmethod
    def _read(sock, n):
        data = b""
        while len(data) < n:
            part = sock.recv(n - len(data))
            if not part:
                raise AdminError("connection closed")
            data += part
        return data

    def list_all(self, page=10000):
        after = b""
        while True:
            status, payload = self._call(LCP_LIST, struct.pack(">IB", page, len(after)) + after)
            if status != LCP_OK:
                raise AdminError(f"{self.node}: list status {status}")
            (count,) = struct.unpack_from(">I", payload, 0)
            pos = 4
            for _ in range(count):
                chunk_id = payload[pos:pos + 32].decode()
                length, sealed, mtime_ms = struct.unpack_from(">QBQ", payload, pos + 32)
                pos += 32 + 17
                after = chunk_id.encode()
                yield chunk_id, length, bool(sealed), mtime_ms
            if not payload[pos] or count == 0:
                return

    def inspect(self, chunk_id, deep):
        status, payload = self._call(LCP_INSPECT, chunk_id.encode() + bytes([deep]))
        if status != LCP_OK:
            raise AdminError(f"{self.node}: cannot inspect {chunk_id}, status {status}")
        return struct.unpack(">QI", payload)

    def delete(self, chunk_id):
        status, _ = self._call(LCP_DELETE, chunk_id.encode())
        return status

    def stat(self, chunk_id):
        status, payload = self._call(LCP_STAT, chunk_id.encode())
        if status != LCP_OK:
            return status, None
        length, crc, sealed, mtime_ms = struct.unpack(">QIBQ", payload)
        return status, {"len": length, "crc": crc, "sealed": bool(sealed), "mtime_ms": mtime_ms}

    def read(self, chunk_id, offset, count):
        status, payload = self._call(LCP_READ, chunk_id.encode() + struct.pack(">QI", offset, count))
        if status != LCP_OK:
            return status, b""
        (n,) = struct.unpack_from(">I", payload, 0)
        return status, payload[4:4 + n]


def load_inventory(path):
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def meta_endpoints(inventory):
    return [f"http://{p['host']}:{p['http_port']}" for p in inventory["processes"] if p["role"] == "meta"]


def chunk_clients(inventory):
    return {p["id"]: ChunkAdmin(p["id"], f"{p['host']}:{p['port']}") for p in inventory["processes"] if p["role"] == "chunk"}
