"""Bind Docker's guest image IDs to the exact exported host config and layers."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile


def inspect(tag):
    return json.loads(subprocess.check_output(['docker', 'image', 'inspect', tag]))[0]


def sha256(data):
    return 'sha256:' + hashlib.sha256(data).hexdigest()


def blob_name(digest):
    return 'blobs/sha256/' + digest.split(':', 1)[1]


def bound_manifest(archive, digest, config, layers, seen=None):
    seen = set() if seen is None else seen
    if digest in seen:
        return None
    seen.add(digest)
    try:
        data = archive.extractfile(blob_name(digest)).read()
    except KeyError:
        return None
    if sha256(data) != digest:
        raise RuntimeError(f'exported OCI blob differs from digest {digest}')
    entry = json.loads(data)
    if (entry.get('config', {}).get('digest') == config
            and [blob_name(item['digest']) for item in entry.get('layers', [])] == layers):
        return digest
    for descriptor in entry.get('manifests', []):
        found = bound_manifest(archive, descriptor['digest'], config, layers, seen)
        if found is not None:
            return found
    return None


def export(paths):
    images = {}
    for path in paths:
        with tarfile.open(path) as archive:
            for image in json.load(archive.extractfile('manifest.json')):
                config = archive.extractfile(image['Config']).read()
                config_id = sha256(config)
                if Path(image['Config']).name != config_id.split(':', 1)[1]:
                    raise RuntimeError(f'{path} archive config has a conflicting digest')
                diff_ids = json.loads(config)['rootfs']['diff_ids']
                for tag in image['RepoTags']:
                    original = inspect(tag)
                    if original['RootFS']['Layers'] != diff_ids:
                        raise RuntimeError(f'{tag} archive differs from the original layer order')
                    image_id = original['Id']
                    manifest_id = None
                    if image_id != config_id:
                        manifest_id = bound_manifest(archive, image_id, config_id, image['Layers'])
                        if manifest_id is None:
                            raise RuntimeError(f'{tag} manifest does not bind the archive configuration and layers')
                    images[tag] = {'host_id': image_id, 'config_id': config_id, 'diff_ids': diff_ids,
                                   'platform_manifest_id': manifest_id,
                                   'registry_digests': original['RepoDigests'] or []}
    return images


def verify(expected):
    images = {}
    for tag, row in expected.items():
        observed = inspect(tag)
        if observed['Id'] not in (row['host_id'], row['config_id']) or observed['RootFS']['Layers'] != row['diff_ids']:
            raise RuntimeError(f'{tag} guest image differs from the exported configuration or layers')
        images[tag] = {**row, 'guest_id': observed['Id']}
    return images


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--export', type=Path, nargs='+')
    modes.add_argument('--verify', type=Path)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    evidence = export(args.export) if args.export else verify(json.loads(args.verify.read_text()))
    with args.out.open('x') as stream:
        json.dump(evidence, stream, indent=2)
        stream.write('\n')


if __name__ == '__main__':
    main()
