# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Bramble manifest wire encoding and RFC 6962 tree construction."""
import hashlib
import json
import re
import struct

CHUNK = 4 * 1024 * 1024
MODEL = re.compile(r'[a-z0-9][a-z0-9-]{0,62}\Z')
VERSION = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,62}\Z')
NAME = re.compile(r'[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}\Z')
DIGEST = re.compile(r'[0-9a-f]{64}\Z')


def canonical(value):
    return json.dumps(value, separators=(',', ':'), sort_keys=True, ensure_ascii=False, allow_nan=False).encode()


def valid(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def chunks(files):
    for entry in files:
        for i, digest in enumerate(entry['chunks']):
            offset = i * CHUNK
            yield entry['name'], offset, min(CHUNK, entry['bytes'] - offset), digest


def root_of(files):
    leaves = [hashlib.sha256(b'\x00bramble-leaf-v2\x00' + name.encode() + b'\x00' +
              struct.pack('>QQ', offset, length) + bytes.fromhex(digest)).digest()
              for name, offset, length, digest in chunks(files)]
    if not leaves:
        raise ValueError('release has no chunks')
    while len(leaves) > 1:
        leaves = [hashlib.sha256(b'\x01' + leaves[i] + leaves[i+1]).digest() if i+1 < len(leaves)
                  else leaves[i] for i in range(0, len(leaves), 2)]
    return leaves[0].hex()


def manifest(model, version, files):
    return {'model': model, 'version': version, 'files': files, 'format': 'bramble-manifest-v2',
            'chunk_bytes': CHUNK, 'total_bytes': sum(e['bytes'] for e in files), 'merkle_root': root_of(files)}


def validate(raw, expected=None):
    m = json.loads(raw)
    if not isinstance(m, dict) or set(m) != {'model','version','files','format','chunk_bytes','total_bytes','merkle_root'}:
        raise ValueError('manifest fields')
    if not valid(MODEL, m['model']) or not valid(VERSION, m['version']) or not isinstance(m['files'], list):
        raise ValueError('manifest labels')
    last = ''
    for f in m['files']:
        if not isinstance(f, dict) or set(f) != {'bytes','chunks','name','sha256'}:
            raise ValueError('file fields')
        n, size, digests = f['name'], f['bytes'], f['chunks']
        if not valid(NAME,n) or n == 'MANIFEST.json' or n <= last or type(size) is not int or not 0 <= size < 2**64:
            raise ValueError('file metadata')
        if not valid(DIGEST,f['sha256']) or not isinstance(digests,list) or len(digests) != (size+CHUNK-1)//CHUNK:
            raise ValueError('file digests')
        if not all(valid(DIGEST,d) for d in digests):
            raise ValueError('chunk digest')
        last = n
    computed = manifest(m['model'], m['version'], m['files'])
    if canonical(computed) != raw or (expected is not None and computed['merkle_root'] != expected):
        raise ValueError('manifest content or root mismatch')
    return computed
