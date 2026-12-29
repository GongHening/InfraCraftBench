# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Read-only client of the deployment's BlobStore (bearer token, HTTP/1.1)."""
import hashlib
import json
import os
import time
import urllib.error
import urllib.request

CHUNK = 1 << 20


class BlobError(Exception):
    pass


class BlobStore:
    def __init__(self, url, token, timeout=120.0, attempts=3):
        self.url = url.rstrip("/")
        self.token = token
        self.timeout = timeout
        self.attempts = attempts

    @classmethod
    def from_env(cls, variable="JUNIPER_BLOBSTORE"):
        config = json.loads(os.environ[variable])
        return cls(config["url"], config["token"])

    def _open(self, key, headers=None):
        request = urllib.request.Request(self.url + "/" + key.lstrip("/"),
                                         headers={"Authorization": "Bearer " + self.token, **(headers or {})})
        last = None
        for attempt in range(self.attempts):
            try:
                return urllib.request.urlopen(request, timeout=self.timeout)
            except urllib.error.HTTPError as error:
                if error.code < 500:
                    raise BlobError("%s: HTTP %d" % (key, error.code)) from error
                last = error
            except OSError as error:
                last = error
            time.sleep(0.2 * (attempt + 1))
        raise BlobError("%s: %s" % (key, last))

    def read(self, key, limit=1 << 20):
        """A small object (a manifest) in memory."""
        with self._open(key) as response:
            data = response.read(limit + 1)
        if len(data) > limit:
            raise BlobError("%s: larger than %d bytes" % (key, limit))
        return data

    def download(self, key, path):
        """Streams an object into ``path``; returns (bytes, sha256 hex)."""
        digest = hashlib.sha256()
        size = 0
        with self._open(key) as response, open(path, "wb") as output:
            while True:
                block = response.read(CHUNK)
                if not block:
                    break
                digest.update(block)
                size += len(block)
                output.write(block)
        return size, digest.hexdigest()


def file_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        while True:
            block = stream.read(CHUNK)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()
