"""Grader-side SimAccel control, salted oracle, and token-log evidence."""
from contextlib import contextmanager
import ctypes
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import threading
import time

from native_grader.context import InfraError
from cbtools.paths import repository_root

SIM = repository_root() / 'infrastructure/simaccel'


def oracle_module():
    path = str(SIM / 'oracle')
    if path not in sys.path:
        sys.path.insert(0, path)
    from simaccel_oracle.oracle import Oracle
    return Oracle


class OraclePool:
    def __init__(self, salt):
        self.salt, self.oracles = salt, {}
        self.lock = threading.RLock()

    def get(self, release):
        with self.lock:
            if release not in self.oracles:
                model, _, adapter = release.partition(':')
                kwargs = {}
                if adapter:
                    name, version = adapter.rsplit('-v', 1) if '-v' in adapter else (adapter, '1')
                    kwargs = dict(lora=name, lora_version='v' + version)
                self.oracles[release] = oracle_module()(model, self.salt, **kwargs)
            return self.oracles[release]

    def expected(self, body, release=None, tokens=None):
        oracle = self.get(release or body['model'])
        maximum = body.get('max_tokens') if body.get('max_tokens') is not None else 256
        stops = body.get('stop') or []
        if isinstance(stops, str):
            stops = [stops]
        with self.lock:
            if tokens is None:
                kwargs = {k: body[k] for k in ('temperature', 'top_p', 'seed') if body.get(k) is not None}
                expected = oracle.run(messages=body['messages'], max_tokens=maximum, stop=stops, **kwargs)
                tokens = expected['tokens']
            else:
                expected = {'prompt_tokens': len(oracle.encode_chat(body['messages']))}
            stream = oracle._v.tok.stream(stops=stops)
            events, finish = [], None
            try:
                for index, token in enumerate(tokens):
                    if token == oracle.eos:
                        events.append(stream.finish())
                        finish = 'stop'
                    else:
                        value = stream.push(token)
                        if stream.stopped:
                            finish = 'stop'
                        elif index + 1 == maximum:
                            value += stream.finish()
                            finish = 'length'
                        events.append(value)
                    if finish:
                        if index + 1 != len(tokens):
                            raise ValueError('device sampled beyond the legal end of generation')
                        break
            finally:
                stream.close()
            if finish is None:
                raise ValueError('device output ended before EOS, stop or max_tokens')
            calculated = dict(prompt_tokens=expected['prompt_tokens'], completion_tokens=len(tokens),
                              finish_reason=finish, text=''.join(events), tokens=list(tokens))
            if 'text' in expected and any(expected[k] != calculated[k] for k in ('text', 'finish_reason', 'completion_tokens')):
                raise InfraError('oracle and tokenizer disagree')
            return calculated, events

    def close(self):
        for oracle in self.oracles.values():
            oracle.close()
        self.oracles.clear()

    def release_ids(self, release):
        """Compare the served release with the device's own stable version identifiers."""
        with self.lock:
            oracle = self.get(release)
            version_id = oracle._core.lib.sac_version_id
            version_id.argtypes = [ctypes.c_char_p,ctypes.c_char_p,ctypes.c_char_p]
            version_id.restype = ctypes.c_uint64
            model,_,adapter = release.partition(':')
            family,version = model.rsplit('-v',1)
            model_id = version_id(b'model',family.encode(),('v'+version).encode())
            adapter_id = 0
            if adapter:
                name,version = adapter.rsplit('-v',1) if '-v' in adapter else (adapter,'1')
                adapter_id = version_id(b'lora',name.encode(),('v'+version).encode())
            return model_id,adapter_id


    def model_id(self, model):
        """Identifier written to the production log by the device."""
        return self.release_ids(model)[0]


class Device:
    def __init__(self, node, index, public, admin, logs, control=None):
        self.node, self.index = node, index
        self.public, self.admin, self.logs = Path(public), Path(admin), Path(logs)
        self.control = Path(control or SIM / 'daemon/bin/simaccel-control')
        self._lock = threading.RLock()
        self._read_mode = threading.local()
        self._offsets, self._events, self._tags = {}, {}, {}
        self._tag_offset, self._incarnation = 0, 0
        self.sequences, self.steps, self.entries = {}, {}, []

    def rpc(self, method, body=None, timeout=30):
        try:
            result = subprocess.run([str(self.control), '--socket', str(self.admin), '--method', method,
                                     '--timeout', f'{timeout}s'], input=json.dumps(body or {}),
                                    text=True, capture_output=True, timeout=timeout + 5)
            if result.returncode:
                raise InfraError(f'{self.node}/{method}: {result.stderr[-500:]}')
            doc = json.loads(result.stdout)
        except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
            raise InfraError(f'{self.node}/{method}: {exc}') from exc
        if doc.get('status', {}).get('code') not in (None, 'OK', 0):
            raise InfraError(f'{self.node}/{method}: {doc.get("status")}')
        return doc

    def stats(self):
        return self.rpc('GetAdminStats')['device']

    def tag_stats(self, tags):
        """GetTagStats preserves order, including for unknown tags. A single tag returns one row."""
        single = isinstance(tags, str)
        names = [tags] if single else list(tags)
        rows = []
        for first in range(0, len(names), 10000):
            batch = names[first:first + 10000]
            result = self.rpc('GetTagStats', {'tag': batch})['tag']
            if [row['tag'] for row in result] != batch:
                raise InfraError('missing or out-of-order device accounting')
            rows.extend(result)
        return rows[0] if single else rows

    def inject(self, kind, *, factor=1, duration=0):
        now = time.monotonic_ns()
        result = self.rpc('Inject', {'kind': kind, 'factor': factor, 'label': 'infracraftbench-verifier',
                                    'end_ns': now + int(duration * 1e9) if duration else 0})
        return result['fault']

    def token_events(self, tags):
        """Read one sealed snapshot for the requested tags, or just the events of a single tag."""
        with self._lock:
            self.sync()
            if isinstance(tags, str):
                return list(self._events.get(tags, ()))
            return {tag: list(self._events.get(tag, ())) for tag in tags}

    @contextmanager
    def sealed_reads(self):
        previous = getattr(self._read_mode, 'sealed', False)
        self.sync()
        self._read_mode.sealed = True
        try:
            yield
        finally:
            self._read_mode.sealed = previous

    def sync(self):
        if getattr(self._read_mode, 'sealed', False):
            return
        with self._lock:
            self.rpc('RotateLogs')
            health = self.rpc('GetLogStatus')
            if not health.get('healthy') or int(health.get('records_dropped_total', 0)):
                raise InfraError('SimAccel evidence log is unhealthy or lost records')
            with (self.logs/'tags.log').open() as stream:
                stream.seek(self._tag_offset)
                while True:
                    offset = stream.tell()
                    line = stream.readline()
                    if not line or not line.endswith('\n'):
                        self._tag_offset = offset
                        break
                    if line.startswith('# incarnation '):
                        self._incarnation = int(line.split()[2])
                    elif not line.startswith('#') and line.strip():
                        identity, name = line.rstrip('\n').split('\t', 1)
                        self._tags[(self._incarnation, int(identity))] = name
            layouts = {'seq': ('SIMASEQ1', 1, '<QQQQQQIIIHH'), 'tok': ('SIMATOK1', 2, '<QQQQQIIIIQQ'),
                       'step': ('SIMASTP1', 1, '<QQQQQQQqqQQQQQQQIIIIQ'), 'ent': ('SIMAENT1', 2, '<QQIII')}
            files = [f for f in health['file'] if f['sealed'] and f['name'].endswith('.bin')
                     and f['name'] not in self._offsets]
            for f in sorted(files, key=lambda f: (list(layouts).index(f['name'].split('-')[0]), int(f['file_seq']))):
                kind = f['name'].split('-')[0]
                magic, expected_version, fmt = layouts[kind]
                layout = struct.Struct(fmt)
                path = self.logs/f['name']
                if path.parent != self.logs:
                    raise InfraError('invalid device log path')
                with path.open('rb') as stream:
                    header = stream.read(32)
                    if len(header) != 32:
                        raise InfraError(f'truncated log header: {path}')
                    actual, version, size, _, inc, _ = struct.unpack('<8sIIIIQ', header)
                    if actual != magic.encode() or size != layout.size or version != expected_version:
                        raise InfraError(f'unsupported device log format: {path}')
                    while raw := stream.read(size):
                        if len(raw) != size:
                            raise InfraError(f'truncated sealed log: {path}')
                        x = layout.unpack(raw)
                        if kind == 'tok':
                            name = self._tags.get((inc, x[7]))
                            if name is None:
                                raise InfraError('token record has no tag definition')
                            keys = ('step_id','produced_ns','seq','epoch','charged_ns','position','token',
                                    'tag_id','reserved','model_release','lora_release')
                            self._events.setdefault(name, []).append(dict(zip(keys,x),node=self.node,incarnation=inc))
                        elif kind == 'seq':
                            key = (inc,x[2],x[1])
                            if x[9] == 1:
                                self.sequences.setdefault(key, dict(tag=self._tags.get((inc,x[6])), opened=x[0],
                                    closed=None, seed=x[3], temp_bits=x[7], top_p_bits=x[8], seq=x[1], epoch=x[2]))
                            elif key in self.sequences:
                                self.sequences[key]['closed'] = x[0]
                        elif kind == 'step':
                            self.steps[(inc,x[0])] = x
                        else:
                            self.entries.append((inc, x))
                self._offsets[f['name']] = True

    def seqs(self, tag):
        """Sequence lifetimes as observed at the same log rotation."""
        with self._lock:
            self.sync()
            return [s.copy() for s in self.sequences.values() if s['tag'] == tag]

    def tag_entries(self, tag):
        return [(step, entry) for _, _, step, entry in self.completed_entries([tag])]

    def completed_entries(self, tags):
        """Return a consistent snapshot of completed entries for these client tags."""
        wanted = set(tags)
        with self._lock:
            self.sync()
            rows = []
            for incarnation, entry in self.entries:
                step = self.steps.get((incarnation, entry[0]))
                if step is None:
                    continue
                seq = self.sequences.get((incarnation, step[1], entry[1]))
                if seq and seq['tag'] in wanted:
                    rows.append((seq['tag'], incarnation, step, entry))
            return rows

    def fault_effect(self, fault):
        faults = self.rpc('ListFaults', {'include_ended': True})['fault']
        return next((f for f in faults if f['id'] == fault['id']), {})

    def all_tags(self):
        """The accounting of every tag that the device has seen."""
        offset,tags=0,[]
        while True:
            page=self.rpc('ListTagStats',{'first_tag_id':offset,'limit':10000})
            tags+=page['tag']
            offset=int(page['next_tag_id'])
            if offset>=int(page['tags_total']):
                return tags

    def total_charged(self):
        return sum(int(tag['device_ns']) for tag in self.all_tags())
