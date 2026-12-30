# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A durable manifest publishes all four immutable stage shards together."""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import time

from heron_workload.state import SHARD_FILES, capture_stage, read_shard, restore_stage, write_shard

from . import comm
from .config import GLOBAL_BATCH, SUPPORTED_SEQ_LENS


def integer(low, high=2 ** 63 - 1):
    return lambda value: type(value) is int and low <= value <= high


def text(pattern):
    return lambda value: type(value) is str and re.fullmatch(pattern, value) is not None


def mapping(fields):
    """An object with exactly these fields, each of which meets its own condition."""
    return lambda value: (type(value) is dict and value.keys() == fields.keys()
                          and all(valid(value[name]) for name, valid in fields.items()))


# checkpoint-manifest.schema.json, with the stage order and the file set that checkpoint.md requires.
valid_file = mapping({'name': SHARD_FILES.__contains__, 'bytes': integer(1), 'sha256': text('[0-9a-f]{64}')})
valid_shard = mapping({
    'stage': integer(0, 3), 'dir': text('shards/[0-9]{8}/[A-Za-z0-9._-]{1,64}/stage-[0-3]'),
    'files': lambda files: (type(files) is list and all(map(valid_file, files))
                            and sorted(item['name'] for item in files) == sorted(SHARD_FILES))})
valid_manifest = mapping({
    'format': text('heron-checkpoint-manifest-v2'), 'job_id': text('j-[0-9a-f]{12}'),
    'attempt_id': text('[A-Za-z0-9._-]{1,64}'), 'step': integer(0), 'next_step': integer(1), 'stages': integer(4, 4),
    'global_batch': integer(GLOBAL_BATCH, GLOBAL_BATCH), 'schedule': text('1f1b|gpipe'), 'seed': integer(0),
    'micro_batches': integer(1, GLOBAL_BATCH), 'max_steps': integer(1, 100000),
    'seq_len': lambda value: type(value) is int and value in SUPPORTED_SEQ_LENS, 'created_unix_ms': integer(0),
    'shards': lambda shards: (type(shards) is list and all(map(valid_shard, shards))
                              and [shard['stage'] for shard in shards] == [0, 1, 2, 3])})


def shard_dir(step, attempt, stage):
    return f'shards/{step:08d}/{attempt}/stage-{stage}'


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


class InvalidManifest(Exception):
    """Its text is one of the reasons of checkpoint.md."""


class StageCheckpointer:
    def __init__(self, cfg, state, audit):
        self.cfg, self.state, self.audit = cfg, state, audit
        self.root = cfg.ckpt_root / cfg.job_id
        self.manifests = self.root / 'manifests'

    def _identity(self, step, attempt):
        return {'format': 'heron-checkpoint-manifest-v2', 'job_id': self.cfg.job_id,
                'attempt_id': attempt, 'step': step, 'next_step': step + 1, 'stages': self.cfg.stages,
                'global_batch': GLOBAL_BATCH, 'schedule': self.cfg.spec.schedule, **self.cfg.spec.codec_identity()}

    def _validate(self, path):
        """Return a manifest that can be restored. The first reason of checkpoint.md that applies rejects it."""
        step = int(path.stem)
        try:
            manifest = json.loads(path.read_text())
            if not valid_manifest(manifest):
                raise InvalidManifest('schema')
            attempt, shards = manifest['attempt_id'], manifest['shards']
            if (any(manifest[name] != value for name, value in self._identity(step, attempt).items())
                    or any(shard['dir'] != shard_dir(step, attempt, shard['stage']) for shard in shards)):
                raise InvalidManifest('identity_mismatch')
            files = [(self.root / shard['dir'] / item['name'], item) for shard in shards for item in shard['files']]
            if not all(stat.S_ISREG(file.lstat().st_mode) for file, _ in files):
                raise InvalidManifest('missing_file')
            if any(file.stat().st_size != item['bytes'] for file, item in files):
                raise InvalidManifest('size_mismatch')
            if any(digest(file) != item['sha256'] for file, item in files):
                raise InvalidManifest('checksum_mismatch')
            for shard in shards:
                extra = json.loads((self.root / shard['dir'] / 'extra.json').read_text())
                expected = {**self.cfg.spec.codec_identity(), 'stage': shard['stage'], 'stages': self.cfg.stages,
                            'completed_step': step, 'next_step': step + 1, 'global_batch': GLOBAL_BATCH,
                            'dataset_manifest_sha256': self.state['dataset_manifest_sha256']}
                if type(extra) is not dict or any(extra.get(name) != value for name, value in expected.items()):
                    raise InvalidManifest('identity_mismatch')
        except (FileNotFoundError, NotADirectoryError) as error:
            raise InvalidManifest('missing_file') from error
        except ValueError as error:  # not JSON, or not even UTF-8
            raise InvalidManifest('schema') from error
        return manifest

    def restore(self):
        manifest = None
        if self.cfg.is_first:
            for path in sorted(self.manifests.glob('[0-9]' * 8 + '.json'), reverse=True):
                try:
                    manifest = self._validate(path)
                    break
                except InvalidManifest as error:
                    # The controller reconciles these durable notifications even
                    # when it was unavailable during the restore.
                    meta = self.root / 'meta' / f'rejected-{self.cfg.attempt_id}-{path.stem}.json'
                    publish(meta, meta.with_suffix('.tmp'), {'step': int(path.stem), 'reason': str(error),
                            'attempt_id': self.cfg.attempt_id})
        manifest = comm.broadcast(manifest)
        if manifest is None:
            return None, 0
        shard = self.root / manifest['shards'][self.cfg.stage]['dir']
        return manifest['step'], restore_stage(self.state, read_shard(shard))

    def maybe_save(self, step, final=False):
        if not final and (step + 1) % self.cfg.spec.interval_steps:
            return False
        snapshot = capture_stage(self.state, step)
        self.audit.checkpoint_ready(step)
        relative = shard_dir(step, self.cfg.attempt_id, self.cfg.stage)
        directory = self.root / relative
        write_shard(directory, snapshot)
        del snapshot
        files = []
        for name in sorted(SHARD_FILES):
            path = directory / name
            sync(path)
            files.append({'name': name, 'bytes': path.stat().st_size, 'sha256': digest(path)})
        for path in (directory, directory.parent, directory.parent.parent, self.root / 'shards', self.root,
                     self.root.parent):
            sync(path)
        self.audit.checkpoint_staged(step, directory)
        shards = comm.gather({'stage': self.cfg.stage, 'dir': relative, 'files': files}, self.cfg.stage,
                             self.cfg.stages)
        if self.cfg.is_first:
            manifest = {**self._identity(step, self.cfg.attempt_id), 'created_unix_ms': time.time_ns() // 1_000_000,
                        'shards': shards}
            publish(self.manifests / f'{step:08d}.json', self.manifests / f'.tmp-{step:08d}-{self.cfg.attempt_id}', manifest)
            sync(self.root)
        comm.barrier()
        return True
