# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The cache volume of a node: published releases, staged downloads, leases and activations."""
from collections import defaultdict
import hashlib
import json
import os
import shutil
import stat
import threading
import time
import uuid

from bramble_loader.manifest import canonical, chunks, validate
from common import TEMPORARY, durable, fsync_dir

MARGIN = 4096  # room for the growth of the state file during a download


def size_under(directory):
    """Bytes in the regular files below a directory. Files may disappear during the walk."""
    total = 0
    for base, _, names in os.walk(directory):
        for name in names:
            try:
                info = os.lstat(os.path.join(base, name))
            except FileNotFoundError:
                continue
            if stat.S_ISREG(info.st_mode):
                total += info.st_size
    return total


def read_part(path, offset, length):
    with path.open('rb') as f:
        f.seek(offset)
        return f.read(length)


def check_tree(path, manifest):
    """Raises ValueError unless the directory holds exactly the files of the manifest with their digests."""
    if {p.name for p in path.iterdir()} != {'MANIFEST.json', *(e['name'] for e in manifest['files'])}:
        raise ValueError('extra or missing files')
    for entry in manifest['files']:
        file = path / entry['name']
        info = file.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size != entry['bytes']:
            raise ValueError('invalid file ' + entry['name'])
        whole = hashlib.sha256()
        with file.open('rb') as f:
            while block := f.read(2**20):
                whole.update(block)
        if whole.hexdigest() != entry['sha256']:
            raise ValueError('digest mismatch in ' + entry['name'])


class Release:
    """A release on this node, either published or as far as its download has verified it."""

    def __init__(self, manifest, state):
        self.manifest, self.state = manifest, state
        self.places = {}  # digest -> every (file name, offset, length) where the release uses it
        for name, offset, length, digest in chunks(manifest['files']):
            self.places.setdefault(digest, []).append((name, offset, length))
        self.verified = set()
        self.bytes = 0

    def add(self, digest):
        if digest not in self.verified:
            self.verified.add(digest)
            self.bytes += sum(length for *_, length in self.places[digest])


class Cache:
    """Everything here is guarded by `lock`. Reading and hashing weights happens without it."""

    def __init__(self, directory, capacity):
        self.dir, self.capacity = directory, capacity
        self.published, self.staging, self.trash = (directory / name for name in ('releases', 'staging', 'trash'))
        for path in (self.published, self.staging, self.trash):
            path.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.space = threading.Condition(self.lock)  # the protection of a release may have ended
        self.releases = {}                           # root -> Release
        self.roots = defaultdict(set)                # digest -> roots with a verified copy
        self.index = directory / 'state.json'
        self.state = json.loads(self.index.read_bytes()) if self.index.exists() else {}
        for key in ('active', 'previous', 'activation', 'leases', 'version', 'lru', 'quarantine', 'incidents'):
            self.state.setdefault(key, {})
        self.dirty = False
        self.recover()

    def recover(self):
        """Keeps exactly the published releases that still match their manifest."""
        for path in list(self.trash.iterdir()):
            self.delete(path)
        for path in list(self.dir.glob('*' + TEMPORARY)):
            path.unlink()
        for path in list(self.published.iterdir()):
            try:
                manifest = validate((path / 'MANIFEST.json').read_bytes(), path.name)
                check_tree(path, manifest)
            except (OSError, ValueError) as exc:
                print(f'discarding {path}: {exc}', flush=True)
                self.discard(path)
                continue
            release = self.releases[path.name] = Release(manifest, 'published')
            for digest in release.places:
                self.add(path.name, digest)
        # A completed rollout can leave a binding to a damaged publication. Keep the
        # activation history for a possible withdrawal, but never report a missing root.
        for model, root in self.state['active'].items():
            if root and not self.is_published(root):
                self.change('active', model, None)
        self.flush()

    # -- durable state -------------------------------------------------------

    def save(self):
        durable(self.index, canonical(self.state))
        self.dirty = False

    def flush(self):
        """Nothing may be reported or answered before it is on disk."""
        if self.dirty:
            self.save()

    def change(self, table, key, value):
        if self.state[table].get(key) != value:
            self.state[table][key] = value
            self.dirty = True

    # -- releases and chunks -------------------------------------------------

    def is_published(self, root):
        return root in self.releases and self.releases[root].state == 'published'

    def path(self, root):
        return (self.published if self.is_published(root) else self.staging) / root

    def add(self, root, digest):
        self.releases[root].add(digest)
        self.roots[digest].add(root)

    def forget(self, root):
        release = self.releases.pop(root, None)
        for digest in release.verified if release else ():
            self.roots[digest].discard(root)
            if not self.roots[digest]:
                del self.roots[digest]

    def copies(self, digest):
        for root in self.roots.get(digest, ()):
            for name, offset, length in self.releases[root].places[digest]:
                yield self.path(root) / name, offset, length

    def read(self, digest):
        """The chunk from its first intact copy, or None. A file can be damaged after its publication."""
        tried = set()
        while True:
            with self.lock:
                copy = next((c for c in self.copies(digest) if c not in tried), None)
            if copy is None:
                return None
            tried.add(copy)
            try:
                data = read_part(*copy)
            except OSError:
                continue  # evicted, or renamed by its publication
            if hashlib.sha256(data).hexdigest() == digest:
                return data

    @staticmethod
    def delete(path):
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)
        else:
            path.unlink()

    def discard(self, path):
        """Deletes a tree. Under its own name it is either complete or absent."""
        grave = self.trash / uuid.uuid4().hex
        os.rename(path, grave)
        fsync_dir(path.parent)
        self.delete(grave)

    # -- space ---------------------------------------------------------------

    def protected(self):
        self.expire()
        return {*self.state['active'].values(), *self.state['previous'].values(),
                *(lease['root'] for lease in self.state['leases'].values())}

    def reserve(self, needed):
        """Makes room by evicting the least recently used releases, or none if that is not enough."""
        missing = size_under(self.dir) + needed - self.capacity
        victims, protected = [], self.protected()
        for root in sorted(self.releases, key=lambda root: self.state['lru'].get(root, 0)):
            if missing <= 0:
                break
            if self.is_published(root) and root not in protected:
                victims.append(root)
                missing -= size_under(self.published / root)
        if missing > 0:
            return False
        if victims:
            self.evict(victims)
        return True

    def evict(self, victims):
        used, versions = self.state['lru'], self.state['version']
        self.state['lru'] = {root: t for root, t in used.items() if root not in victims}
        self.state['version'] = {name: root for name, root in versions.items() if root not in victims}
        self.save()  # first, so that no version name outlives its files
        for root in victims:
            self.forget(root)
            self.discard(self.published / root)

    # -- downloads -----------------------------------------------------------

    def begin(self, root, manifest):
        """Starts the record of a download. Whatever an earlier attempt has verified is checked again."""
        self.forget(root)
        self.releases[root] = Release(manifest, 'downloading')
        return self.releases[root]

    def stage(self, root):
        """Creates the files of a download at full size, which reserves their space. False if they do not fit."""
        path, manifest = self.staging / root, self.releases[root].manifest
        raw = canonical(manifest)
        if not self.reserve(manifest['total_bytes'] + len(raw) + MARGIN - size_under(path)):
            return False
        path.mkdir(exist_ok=True)
        names = {entry['name'] for entry in manifest['files']}
        for stray in [p for p in path.iterdir() if p.name not in names]:
            stray.unlink()  # a process that died may have left a temporary file
        for entry in manifest['files']:
            with (path / entry['name']).open('ab') as f:
                f.truncate(entry['bytes'])
        durable(path / 'MANIFEST.json', raw)
        fsync_dir(self.staging)
        return True

    def is_staged(self, root, digest):
        """Recover every occurrence if a crash left even one intact staged copy."""
        repair, intact = [], None
        try:
            for name, offset, length in self.releases[root].places[digest]:
                data = read_part(self.staging / root / name, offset, length)
                if hashlib.sha256(data).hexdigest() == digest:
                    intact = data
                else:
                    repair.append((name, offset, length))
        except (KeyError, OSError):
            return False
        if intact is None:
            return False
        self.write(root, repair, intact)
        return True

    def write(self, root, places, data):
        for name, offset, _ in places:
            with (self.staging / root / name).open('r+b') as f:
                f.seek(offset)
                f.write(data)
                f.flush()
                os.fsync(f.fileno())

    def seal(self, root):
        """The last check of a download. Afterwards one rename may publish it."""
        path = self.staging / root
        check_tree(path, self.releases[root].manifest)
        for file in path.iterdir():
            with file.open('r+b') as f:
                os.fsync(f.fileno())
        fsync_dir(path)

    def publish(self, root):
        os.rename(self.staging / root, self.published / root)
        fsync_dir(self.published)
        fsync_dir(self.staging)
        self.releases[root].state = 'published'
        self.change('lru', root, time.time_ns())

    def abandon(self, keep):
        """Deletes every download that is not in `keep`, also one that an earlier process has left."""
        for root in [root for root in self.releases if root not in keep and not self.is_published(root)]:
            self.forget(root)
        for path in [path for path in self.staging.iterdir() if path.name not in keep]:
            self.discard(path)
            self.space.notify_all()

    # -- activation ----------------------------------------------------------

    def bind(self, order):
        self.change('version', order['model'] + '/' + order['version'], order['root'])

    def activate(self, order):
        model, root = order['model'], order['root']
        current = self.state['activation'].get(model, {})
        if current.get('rollout') == order['rollout']:
            # The same live rollout may have just repaired its discarded publication.
            self.change('active', model, root)
            return
        self.switch(model, root)
        self.change('activation', model, {'rollout': order['rollout'], 'version': order['version'],
                                          'before': current.get('version')})

    def withdraw(self, order):
        """Undoes an aborted rollout, for its own model only."""
        model, name = order['model'], order['model'] + '/' + order['version']
        current = self.state['activation'].get(model, {})
        if current.get('rollout') == order['rollout']:
            self.switch(model, order['previous'])
            self.change('activation', model, {'version': current['before']})
        if self.state['version'].get(name) == order['root']:
            # The name may have been sealed again since the restored release was activated.
            if self.state['activation'].get(model, {}).get('version') == order['version']:
                self.change('version', name, self.state['active'].get(model))
            elif not self.is_published(order['root']):
                del self.state['version'][name]
                self.dirty = True

    def switch(self, model, root):
        """The previous release stays the previous one when a rollout activates the same root again."""
        active = self.state['active'].get(model)
        if active != root:
            self.change('previous', model, active)
            self.change('active', model, root)
            self.space.notify_all()

    # -- leases --------------------------------------------------------------

    def expire(self):
        now, leases = time.time(), self.state['leases']
        for ident in [i for i, lease in leases.items() if lease['expires'] is not None and lease['expires'] <= now]:
            del leases[ident]

    def grant(self, root, holder, ttl=None):
        """A lease of `ttl` ms. Without a TTL it is a pin, which lasts until it is deleted."""
        ident = f'pin:{holder}:{root}' if ttl is None else uuid.uuid4().hex
        self.state['leases'][ident] = {'root': root, 'holder': holder, 'ttl': ttl,
                                       'expires': None if ttl is None else time.time() + ttl / 1000}
        self.state['lru'][root] = time.time_ns()
        self.save()
        return ident

    def renew(self, lease):
        lease['expires'] = time.time() + lease['ttl'] / 1000
        self.save()

    def revoke(self, idents):
        for ident in idents:
            del self.state['leases'][ident]
        self.save()
        self.space.notify_all()
