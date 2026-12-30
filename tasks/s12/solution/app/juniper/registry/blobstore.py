# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Read-only client of the deployment's BlobStore (bearer token, HTTP/1.1).

A transfer can be refused, end early, deliver a wrong byte or stop while its connection stays open. Both methods
start again from the first byte until the object is complete and, for a download, has the digest of its manifest.
"""
import hashlib
import http.client
import json
import os
import sys
import time
import urllib.error
import urllib.request

CHUNK = 1 << 20
# Connections share the bandwidth, but one that is alive does not pause for seconds.
STALL_SECONDS = 2.0
GIVE_UP_SECONDS = 60.0


class BlobError(Exception):
    """The transfer failed again and again."""


class BlobMissing(BlobError):
    """The store does not have the object or does not accept the token. Trying again does not help."""


class BlobStore:
    def __init__(self, url, token, stall=STALL_SECONDS, give_up=GIVE_UP_SECONDS):
        self.url = url.rstrip("/")
        self.token = token
        self.stall = stall
        self.give_up = give_up

    @classmethod
    def from_env(cls, **options):
        config = json.loads(os.environ["JUNIPER_BLOBSTORE"])
        return cls(config["url"], config["token"], **options)

    def _persist(self, key, transfer):
        """Pass new responses to `transfer` until it returns something other than None."""
        request = urllib.request.Request(self.url + "/" + key.lstrip("/"),
                                         headers={"Authorization": "Bearer " + self.token})
        deadline = time.monotonic() + self.give_up
        stall, pause = self.stall, 0.05
        while True:
            try:
                with urllib.request.urlopen(request, timeout=stall) as response:
                    result = transfer(response)
                if result is not None:
                    return result
                problem = "incomplete or altered"
            except urllib.error.HTTPError as error:
                error.close()
                if error.code < 500:
                    raise BlobMissing("%s: HTTP %d" % (key, error.code)) from error
                problem = "HTTP %d" % error.code
            except (OSError, http.client.HTTPException) as error:
                problem = repr(error)
                stall *= 1.5  # A store that is only slow answers one of the next attempts.
            if time.monotonic() + pause > deadline:
                raise BlobError("%s: %s" % (key, problem))
            sys.stderr.write("blobstore: %s: %s, starting again\n" % (key, problem))
            time.sleep(pause)
            pause = min(2 * pause, 1.0)

    def read(self, key, limit=1 << 20):
        """A small object (a manifest) in memory."""
        def transfer(response):
            data = response.read(limit + 1)
            if len(data) > limit:
                raise BlobMissing("%s: larger than %d bytes" % (key, limit))
            return None if response.length else data  # `length` is what is still to come.

        return self._persist(key, transfer)

    def download(self, key, path, size, sha256):
        """Fill the existing file `path`, which already has the size of the object."""
        def transfer(response):
            digest, received = hashlib.sha256(), 0
            with open(path, "r+b") as output:
                while received <= size and (block := response.read(CHUNK)):
                    digest.update(block)
                    received += len(block)
                    output.write(block)
                output.truncate(size)  # Nothing stays of a response that was too long.
            return True if (received, digest.hexdigest()) == (size, sha256) else None

        self._persist(key, transfer)


def file_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        while block := stream.read(CHUNK):
            digest.update(block)
    return digest.hexdigest()
