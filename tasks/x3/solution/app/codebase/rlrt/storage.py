"""Versioned weights and trainer snapshots in the tenant's conditional object store."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
from urllib.parse import quote, urlsplit
import time

import blobcodec


def digest(data):
    return hashlib.sha256(data).hexdigest()


def request(url, method='GET', data=None, headers=None, timeout=10):
    target = urlsplit(url)
    conn_type = http.client.HTTPSConnection if target.scheme == 'https' else http.client.HTTPConnection
    conn = conn_type(target.hostname, target.port, timeout=timeout)
    try:
        conn.request(method, target.path + ('?' + target.query if target.query else ''), body=data, headers=headers or {})
        res = conn.getresponse()
        return res.status, {k.lower(): v for k, v in res.getheaders()}, res.read()
    finally:
        conn.close()


class StorageError(Exception):
    def __init__(self, status, key):
        super().__init__(f'object operation on {key} returned HTTP {status}')
        self.status = status


class ObjectStore:
    def __init__(self, url, tenant):
        self.tenant = tenant['name']
        self.prefix = url.rstrip('/') + '/v1/b/' + quote(tenant['bucket'], safe='') + '/o/'
        self.auth = {'Authorization': 'Bearer ' + tenant['ostore_credential']}

    def operation(self, method, key, data=None, **headers):
        url = self.prefix + quote(key, safe='')
        attempt = 0
        while True:
            try:
                status, received, raw = request(url, method, data, self.auth | headers)
            except (OSError, http.client.HTTPException):
                status = 0
            else:
                if status < 500 or status not in (502, 503, 504):
                    if status >= 400:
                        raise StorageError(status, key)
                    return received, raw
            time.sleep(min(2, 0.1 * (2 ** min(attempt, 5))))
            attempt += 1

    def get(self, key, want=None):
        conditions = {'If-Match': f'"{want}"'} if want else {}
        headers, body = self.operation('GET', key, **conditions)
        fingerprint = digest(body)
        if headers.get('etag') != f'"{fingerprint}"' or (want and fingerprint != want):
            raise ValueError(f'object digest mismatch for {key}')
        return body, fingerprint

    def put(self, key, data, conditions):
        checksum = digest(data)
        try:
            headers, _ = self.operation('PUT', key, data, **conditions, **{'X-Content-SHA256': checksum})
        except StorageError as error:
            if error.status != 412:
                raise
            # A committed PUT can lose its response. Resolve an ambiguous retry by
            # checking the actual stored digest before acknowledging the operation.
            headers, _ = self.operation('HEAD', key)
        if headers.get('etag') != f'"{checksum}"':
            raise ValueError(f'conditional write conflicts with another value at {key}')
        return checksum

    def write_once(self, args):
        key, data = args
        return self.put(key, data, {'If-None-Match': '*'})

    def publish(self, job_id, version, weights, previous=None):
        header, chunks = blobcodec.encode(weights)
        keys = [blobcodec.shard_key(job_id, version, i) for i in range(len(chunks))]
        manifest = blobcodec.weights_manifest(job_id, self.tenant, version, header, keys)
        key = blobcodec.manifest_key(job_id, version)
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(self.write_once, zip(keys, chunks)))
        sha = self.write_once((key, blobcodec.canonical_json(manifest)))
        pointer = {'format': 'rlpost-latest-v1', 'job_id': job_id, 'version': version,
                   'manifest_key': key, 'manifest_sha256': sha}
        condition = {'If-None-Match': '*'} if previous is None else {'If-Match': f'"{previous}"'}
        current = self.put(blobcodec.latest_key(job_id), blobcodec.canonical_json(pointer), condition)
        return {'version': version, 'manifest_key': key, 'manifest_sha256': sha, 'param_sha256': header['tensor_sha256'],
                'published_at_ms': time.time_ns() // 10**6, 'retained': True}, current, [key, *keys]

    def load(self, job_id, version, want):
        raw, _ = self.get(blobcodec.manifest_key(job_id, version), want)
        manifest = json.loads(raw)
        if (manifest['format'], manifest['job_id'], manifest['tenant'], manifest['version']) != ('rlpost-weights-v1', job_id, self.tenant, version):
            raise ValueError('weight manifest identity mismatch')
        header = manifest['blob']
        blobcodec.validate_header(header)
        if manifest['param_sha256'] != header['tensor_sha256']:
            raise ValueError('published tensor digest mismatch')
        pairs = []
        for i, chunk in enumerate(header['chunks']):
            key = blobcodec.shard_key(job_id, version, i)
            if chunk['key'] != key:
                raise ValueError('weight shard escaped its version')
            pairs.append((key, chunk['sha256']))
        with ThreadPoolExecutor(max_workers=4) as pool:
            chunks = list(pool.map(lambda p: self.get(*p)[0], pairs))
        return blobcodec.decode(header, chunks)

    def checkpoint(self, job_id, version, updates, created_at, snapshot, platform_members):
        import state
        prefix = blobcodec.checkpoint_prefix(job_id, version)
        contents = {'trainer/' + k: v for k, v in state.snapshot_members(snapshot).items()}
        contents.update({'platform/' + k: v for k, v in platform_members.items()})
        members = [{'name': name, 'key': prefix + name, 'sha256': digest(data), 'bytes': len(data)} for name, data in sorted(contents.items())]
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(self.write_once, ((m['key'], contents[m['name']]) for m in members)))
        document = {'format': 'rlpost-checkpoint-v1', 'job_id': job_id, 'tenant': self.tenant, 'version': version,
                    'updates_applied': updates, 'members': members, 'created_at_ms': created_at}
        key = prefix + 'checkpoint.json'
        sha = self.write_once((key, blobcodec.canonical_json(document)))
        item = {'version': version, 'updates_applied': updates, 'manifest_key': key, 'manifest_sha256': sha,
                'committed_at_ms': time.time_ns() // 10**6}
        return item, [key, *(m['key'] for m in members)]

    def restore(self, job_id, item, trainer_state):
        import state
        raw, _ = self.get(item['manifest_key'], item['manifest_sha256'])
        document = json.loads(raw)
        prefix = blobcodec.checkpoint_prefix(job_id, item['version'])
        if (document['format'], document['tenant'], document['job_id'], document['version']) != ('rlpost-checkpoint-v1', self.tenant, job_id, item['version']):
            raise ValueError('checkpoint identity mismatch')
        def read(member):
            if member['key'] != prefix + member['name']:
                raise ValueError('checkpoint member escaped its version')
            data, _ = self.get(member['key'], member['sha256'])
            if len(data) != member['bytes']:
                raise ValueError('checkpoint member length differs')
            return member['name'], data
        with ThreadPoolExecutor(max_workers=4) as pool:
            members = dict(pool.map(read, document['members']))
        snapshot = state.snapshot_from_members({k[8:]: v for k, v in members.items() if k.startswith('trainer/')})
        if snapshot.extra['updates_applied'] != item['updates_applied'] or snapshot.extra['version'] != item['version']:
            raise ValueError('checkpoint boundary mismatch')
        return trainer_state.restore(snapshot)

    def remove(self, keys):
        def delete(key):
            try:
                self.operation('DELETE', key)
            except StorageError as error:
                if error.status != 404:
                    raise
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(delete, keys))
