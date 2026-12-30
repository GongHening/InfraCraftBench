# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Verified read-only mappings protected by individually renewable leases."""
import hashlib
import http.client
import json
import mmap
import os
import threading
import urllib.error
import urllib.request

from .errors import LoaderError
from .manifest import CHUNK, DIGEST, MODEL, VERSION, valid, validate

RETRY_S = 1  # pause and time limit of renewals while the daemon does not answer


class Release:
    def __init__(self, client, lease_id, model, version, root, path):
        self.model, self.version, self.root, self.path = model, version, root, path
        self.files, self._maps = {}, []
        self._client, self._lease = client, lease_id
        self.lease_lost = self.closed = False
        self._done = threading.Event()
        self._thread = threading.Thread(target=self._renew, daemon=True)
        self._thread.start()

    def _renew(self):
        """Renews the lease until close(). A daemon that restarts keeps it, so only its answer can end it."""
        interval = pause = self._client.ttl / 4000
        while not self._done.wait(pause):
            try:
                self._client.request('PUT', '/v1/leases/' + self._lease, timeout=RETRY_S)
                pause = interval
            except LoaderError as exc:
                if exc.code == 'NOT_FOUND':
                    self.lease_lost = True
                    return
                pause = min(interval, RETRY_S)

    def verify(self):
        with open(os.path.join(self.path, 'MANIFEST.json'), 'rb') as f:
            self.manifest = validate(f.read(), self.root)
        for entry in self.manifest['files']:
            with open(os.path.join(self.path, entry['name']), 'rb') as f:
                if os.fstat(f.fileno()).st_size != entry['bytes']:
                    raise ValueError('file size mismatch')
                mapped = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) if entry['bytes'] else b''
            view = memoryview(mapped)
            self.files[entry['name']] = view
            if mapped:
                self._maps.append(mapped)
            whole = hashlib.sha256()
            for i, wanted in enumerate(entry['chunks']):
                with view[i*CHUNK:(i+1)*CHUNK] as data:
                    if hashlib.sha256(data).hexdigest() != wanted:
                        raise ValueError('chunk digest mismatch')
                    whole.update(data)
            if whole.hexdigest() != entry['sha256']:
                raise ValueError('file digest mismatch')

    def close(self):
        if self.closed:
            return
        self.closed = True
        self._done.set()
        self._thread.join()
        for view in self.files.values():
            view.release()
        self.files.clear()
        for mapped in self._maps:
            try:
                mapped.close()
            except BufferError:
                pass  # An engine may still hold its own derived view.
        self._maps.clear()
        try:
            self._client.request('DELETE', '/v1/leases/' + self._lease)
        except LoaderError:
            pass  # An unreachable daemon expires the lease independently.

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class Loader:
    def __init__(self, daemon_url, timeout_s=10.0, holder=None, lease_ttl_ms=30000):
        if type(lease_ttl_ms) is not int or not 5000 <= lease_ttl_ms <= 600000:
            raise LoaderError('INVALID_ARGUMENT', 'invalid lease TTL')
        self.url = daemon_url.rstrip('/')
        self.timeout, self.holder, self.ttl = timeout_s, holder or 'pid-' + str(os.getpid()), lease_ttl_ms

    def request(self, method, path, body=None, timeout=None):
        payload = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.url + path, method=method, data=payload, headers={'Content-Type':'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as res:
                return json.loads(res.read() or b'null')
        except urllib.error.HTTPError as e:
            code = {400:'INVALID_ARGUMENT',404:'NOT_FOUND',409:'NOT_READY'}.get(e.code, 'DAEMON_UNAVAILABLE')
            raise LoaderError(code, str(e)) from e
        except (OSError, ValueError, http.client.HTTPException) as e:
            raise LoaderError('DAEMON_UNAVAILABLE', str(e)) from e

    def open(self, model, version, verify=True, *, expected_root=None):
        return self._open(model, version, expected_root, False)

    def open_active(self, model, expected_root=None):
        return self._open(model, None, expected_root, True)

    def _open(self, model, version, expected, active):
        if not valid(MODEL, model) or (not active and not valid(VERSION,version)) or (expected is not None and not valid(DIGEST,expected)):
            raise LoaderError('INVALID_ARGUMENT', 'invalid release selector')
        path = f'/v1/models/{model}/active' if active else f'/v1/versions/{model}/{version}'
        info = self.request('GET', path)
        if not active and info.get('state') != 'ready':
            raise LoaderError('NOT_READY', 'release is unpublished')
        root = info.get('root') or os.path.basename(info['path'])
        if expected is not None and expected != root:
            raise LoaderError('ROOT_MISMATCH', 'daemon resolved a different root')
        lease = self.request('POST','/v1/leases', {'root':root,'holder':self.holder,'ttl_ms':self.ttl})
        release = Release(self, lease['lease_id'], model, info['version'], root, info['path'])
        try:
            release.verify()
            return release
        except (OSError, ValueError, KeyError, TypeError) as e:
            release.close()
            raise LoaderError('CORRUPT', str(e)) from e
