# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A durable manifest publishes all four immutable stage shards together."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import time

import torch.distributed as dist
from heron_workload.state import SHARD_FILES, capture_stage, read_shard, restore_stage, write_shard


def sync(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def publish(path, temporary, document):
    path.parent.mkdir(parents=True, exist_ok=True)
    with temporary.open('x') as stream:
        json.dump(document, stream, sort_keys=True, separators=(',', ':'), allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)
    sync(path.parent)


class InvalidManifest(ValueError):
    pass


class StageCheckpointer:
    def __init__(self, cfg, state, audit):
        self.cfg, self.state, self.audit = cfg, state, audit
        self.root = cfg.ckpt_root / cfg.job_id
        self.manifests = self.root / 'manifests'

    def _identity(self, step, attempt):
        return {'format': 'heron-checkpoint-manifest-v2', 'job_id': self.cfg.job_id,
                'attempt_id': attempt, 'step': step, 'next_step': step + 1, 'stages': self.cfg.stages,
                'global_batch': 32, 'schedule': self.cfg.spec.schedule, **self.cfg.spec.codec_identity()}

    def _validate(self, path):
        try:
            record = json.loads(path.read_text())
            step, attempt = int(path.stem), record['attempt_id']
            if not isinstance(attempt, str) or not re.fullmatch(r'[A-Za-z0-9._-]{1,64}', attempt) or attempt in ('.', '..'):
                raise InvalidManifest('schema')
            identity = self._identity(step, attempt)
            if set(record) != set(identity) | {'created_unix_ms', 'shards'}:
                raise InvalidManifest('schema')
            if any(type(record[k]) is not type(v) or record[k] != v for k, v in identity.items()):
                raise InvalidManifest('identity_mismatch')
            if type(record['created_unix_ms']) is not int or record['created_unix_ms'] < 0:
                raise InvalidManifest('schema')
            if [x['stage'] for x in record['shards']] != list(range(self.cfg.stages)):
                raise InvalidManifest('schema')
            for stage, shard in enumerate(record['shards']):
                directory = f'shards/{step:08d}/{attempt}/stage-{stage}'
                if (set(shard) != {'dir', 'stage', 'files'} or shard['dir'] != directory
                        or sorted(i['name'] for i in shard['files']) != sorted(SHARD_FILES)):
                    raise InvalidManifest('schema')
                for item in shard['files']:
                    if (set(item) != {'name', 'bytes', 'sha256'} or type(item['bytes']) is not int
                            or item['bytes'] <= 0 or not re.fullmatch('[a-f0-9]{64}', item['sha256'])):
                        raise InvalidManifest('schema')
                    target = self.root / directory / item['name']
                    info = target.lstat()
                    if not stat.S_ISREG(info.st_mode):
                        raise InvalidManifest('missing_file')
                    if info.st_size != item['bytes']:
                        raise InvalidManifest('size_mismatch')
                    if digest(target) != item['sha256']:
                        raise InvalidManifest('checksum_mismatch')
                extra = json.loads((self.root / directory / 'extra.json').read_text())
                fields = {**self.cfg.spec.codec_identity(), 'stage': stage, 'stages': self.cfg.stages,
                          'completed_step': step, 'next_step': step + 1, 'global_batch': 32,
                          'dataset_manifest_sha256': self.state['dataset_manifest_sha256']}
                if any(extra.get(k) != v for k, v in fields.items()):
                    raise InvalidManifest('identity_mismatch')
        except FileNotFoundError as error:
            raise InvalidManifest('missing_file') from error
        except (KeyError, TypeError, json.JSONDecodeError) as error:
            raise InvalidManifest('schema') from error
        return record

    def restore(self):
        selected = [None]
        if self.cfg.is_first:
            for path in sorted(self.manifests.glob('[0-9]' * 8 + '.json'), reverse=True):
                try:
                    selected[0] = self._validate(path)
                    break
                except InvalidManifest as error:
                    # The controller reconciles these durable notifications even
                    # when it was unavailable during the restore.
                    meta = self.root / 'meta' / f'rejected-{self.cfg.attempt_id}-{path.stem}.json'
                    publish(meta, meta.with_suffix('.tmp'), {'step': int(path.stem), 'reason': str(error),
                            'attempt_id': self.cfg.attempt_id})
        dist.broadcast_object_list(selected, src=0)
        manifest = selected[0]
        if manifest is None:
            return None, 0
        shard = self.root / manifest['shards'][self.cfg.stage]['dir']
        return manifest['step'], restore_stage(self.state, read_shard(shard))

    def maybe_save(self, step, final=False):
        if not final and (step + 1) % self.cfg.spec.interval_steps:
            return False
        snapshot = capture_stage(self.state, step)
        self.audit.checkpoint_ready(step)
        relative = f'shards/{step:08d}/{self.cfg.attempt_id}/stage-{self.cfg.stage}'
        directory = self.root / relative
        write_shard(directory, snapshot)
        del snapshot
        files = []
        for name in sorted(SHARD_FILES):
            path = directory / name
            sync(path)
            files.append({'name': name, 'bytes': path.stat().st_size, 'sha256': digest(path)})
        for path in (directory, directory.parent, directory.parent.parent, self.root / 'shards', self.root):
            sync(path)
        self.audit.checkpoint_staged(step, directory)
        shards = [None] * self.cfg.stages if self.cfg.is_first else None
        dist.gather_object({'stage': self.cfg.stage, 'dir': relative, 'files': files}, shards, dst=0)
        if self.cfg.is_first:
            manifest = {**self._identity(step, self.cfg.attempt_id), 'created_unix_ms': time.time_ns() // 1_000_000,
                        'shards': shards}
            publish(self.manifests / f'{step:08d}.json', self.manifests / f'.tmp-{step:08d}-{self.cfg.attempt_id}', manifest)
            sync(self.root)
        dist.barrier()
        return True
