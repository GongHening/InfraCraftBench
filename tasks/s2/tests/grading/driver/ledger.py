"""Preserve a quiescent stopped billing volume and execute its offline exporter."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import time

from facility import DEFAULT_SDK_IMAGE, shell, write


DB_NAME = 'cinder-billing.sqlite3'


def copy_regular(source, target):
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as original:
        if not stat.S_ISREG(os.fstat(original.fileno()).st_mode):
            raise ValueError(f'not a regular billing volume file: {source.name}')
        with target.open('xb') as copy:
            shutil.copyfileobj(original, copy, length=1024 * 1024)
            copy.flush()
            os.fsync(copy.fileno())


COLUMNS = {'unit_id': str, 'tenant': str, 'key': str, 'model': str, 'admitted_ms': int,
           'requests': int, 'prompt_tokens': int, 'completion_tokens': int}


def ledger_rows(raw):
    rows = [json.loads(line) for line in raw.splitlines()]
    for row in rows:
        if (not isinstance(row, dict) or row.keys() != COLUMNS.keys()
                or any(type(row[name]) is not kind or kind is int and row[name] < 0 for name, kind in COLUMNS.items())):
            raise ValueError(f'ledger-export wrote an invalid row: {str(row)[:200]}')
        json.dumps(row, ensure_ascii=False).encode()  # text that no UTF-8 file can hold
    return rows


def export_stopped_volume(app, data, out, *, at_ms, epoch_ms, cpus, sdk_image=DEFAULT_SDK_IMAGE):
    out.mkdir(parents=True, exist_ok=False)
    volume = out / 'volume'
    volume.mkdir(mode=0o755)
    physical = {}
    for suffix in ('', '-journal', '-shm', '-wal'):
        name = DB_NAME + suffix
        dest = volume / name
        try:
            copy_regular(data / name, dest)
        except FileNotFoundError:
            if not suffix:
                raise
            continue
        digest = hashlib.sha256()
        with dest.open('rb') as blob:
            while block := blob.read(1024 * 1024):
                digest.update(block)
        physical[name] = digest.hexdigest()
    for path in (volume, out):
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    volume_digest = hashlib.sha256(json.dumps(physical, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    write(out / 'volume-files.json', physical)
    # SQLite in WAL mode may need -wal/-shm even after the last live
    # connection checkpointed and removed them. Initialize those files
    # on a separate evaluator copy and keep it open during readonly export.
    export_volume = out / 'export-volume'
    shutil.copytree(volume, export_volume)
    with closing(sqlite3.connect(export_volume / DB_NAME)) as db:
        db.execute('PRAGMA schema_version').fetchone()
        process = shell('docker', 'run', '--rm', '--network', 'none', '--read-only', '--cap-drop', 'ALL',
                        '--security-opt', 'no-new-privileges', '--user', '1000:1000', '--pids-limit', '64',
                        '--cpuset-cpus', cpus, '-v', f'{app.resolve()}:/app:ro',
                        '-v', f'{export_volume.resolve()}:/data:ro',
                        sdk_image, '/app/.idd-build/bin/ledger-export', '--data-dir', '/data',
                        timeout=60, check=False)
    (out / 'export.stdout').write_bytes(process.stdout)
    (out / 'export.stderr').write_bytes(process.stderr)
    if process.returncode:
        raise RuntimeError(f'offline ledger exporter failed with exit {process.returncode}')
    rows = ledger_rows(process.stdout)
    for row in rows:
        row['admitted_ms'] -= epoch_ms
    snapshot = {'at_ms': at_ms, 'volume_sha256': volume_digest,
                'export_sha256': hashlib.sha256(process.stdout).hexdigest(), 'rows': rows}
    write(out / 'snapshot.json', snapshot)
    return snapshot


def snapshot_quiescent(facility, out, *, origin_ns, epoch_ms, cpus):
    node = facility.nodes[0]['name']
    container = f'{facility.name}-{node}'
    before = time.monotonic_ns()
    shell('docker', 'pause', container, timeout=15)
    try:
        frozen = time.monotonic_ns()
        state = shell('docker', 'inspect', '--format', '{{.State.Paused}}', container).stdout.decode().strip()
        if state != 'true':
            raise RuntimeError('evaluator did not freeze the billing node for its volume snapshot')
        result = export_stopped_volume(facility.app, facility.data / node / 'data', out,
                                       at_ms=(frozen - origin_ns) / 1e6, epoch_ms=epoch_ms, cpus=cpus,
                                       sdk_image=facility.sdk_image)
        write(out / 'freeze.json', {'node': node, 'container': container, 'before_ns': before,
                                   'frozen_ns': frozen, 'observed_paused': True})
        return result
    finally:
        shell('docker', 'unpause', container, timeout=15)



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('app', 'data', 'out'):
        parser.add_argument(f'--{name}', type=Path, required=True)
    parser.add_argument('--epoch-ms', type=int, required=True)
    parser.add_argument('--cpus', required=True)
    args = parser.parse_args()
    export_stopped_volume(args.app, args.data, args.out, at_ms=time.time_ns() / 1e6 - args.epoch_ms,
                          epoch_ms=args.epoch_ms, cpus=args.cpus,
                          sdk_image=os.environ.get('S2_SDK_IMAGE', DEFAULT_SDK_IMAGE))


if __name__ == '__main__':
    main()
