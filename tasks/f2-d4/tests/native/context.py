"""Inference checks observe HTTP, device records and host counters, never SUT claims alone."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
import dataclasses
import json
import random
import threading
import time
import uuid

import jsonschema
import yaml

from cbtools.grader.context import InfraError, TestFailure, Inconclusive
from cbtools.grader import promparse
from cbtools.grader.f2 import wire


class InferenceContext:
    faulted = False     # set by a check once it injects a device, node or process fault

    def __init__(self, *, pkg, out_dir, test, seed, hidden, constants, endpoints, get_cluster,
                 tools_bin, grader_cpus, redeploy, deploy_cli, quick, run_index=0, schema=None):
        self.pkg, self.out, self.test, self.seed = pkg, out_dir, test, seed
        self.hidden, self.params, self.cal = hidden, hidden['params'], hidden['calibration']
        self.depth = hidden['depth']
        self.endpoints, self._get_cluster = endpoints, get_cluster
        self._redeploy, self._deploy_cli = redeploy, deploy_cli
        self.quick, self.run_index = quick, run_index
        self.tools_bin, self.grader_cpus = tools_bin, grader_cpus
        self.out.mkdir(parents=True, exist_ok=True)
        self.notes = {"case_seed": seed, "case_seed_class": seed // 1000, "case_identity": f"{test['id']}:{seed}"}
        self.records = []
        self.rng = random.Random(seed)
        self._lock = threading.RLock()
        self.documents = {}
        for name in ('openai-subset', 'admin', 'billing', 'rollout'):
            path = self.pkg / f'task/interfaces/{name}.yaml'
            if path.exists():
                self.documents[name] = yaml.safe_load(path.read_text())

    check = staticmethod(wire.require)

    @property
    def cluster(self):
        return self._get_cluster()

    @property
    def devices(self):
        return self.cluster.devices

    @property
    def oracle(self):
        return self.cluster.oracle

    def note(self, name, value):
        with self._lock:
            self.notes[name] = value

    def diagnostic(self, requirement, passed, detail):
        """Record a SHOULD verdict without turning it into a MUST gate failure."""
        with self._lock:
            self.notes.setdefault('requirement_results',{})[requirement] = {
                'status':'PASS' if passed else 'FAIL','detail':detail}

    def addr(self, service='llm', i=None):
        addresses = self.endpoints['services'][service]
        return addresses[self.rng.randrange(len(addresses)) if i is None else i]

    def validate(self, obj, name, document='openai-subset'):
        doc = self.documents[document]
        schema = {'$ref': f'#/components/schemas/{name}', 'components': doc['components']}
        try:
            jsonschema.Draft202012Validator(schema).validate(obj)
        except jsonschema.ValidationError as exc:
            raise TestFailure(f'{name}: {exc.message}') from exc

    def body(self, **changes):
        return {'model': self.params['model']['id'], 'messages': [{'role': 'user', 'content': 'Hello 世界 🌍'}],
                'max_tokens': 32, 'temperature': 0, **changes}

    def headers(self, tenant='bench'):
        if self.depth < 4 or tenant is None:
            return []
        return [('Authorization', 'Bearer ' + self.cluster.tenants[tenant]['api_key'])]

    def chat(self, body=None, *, tenant='bench', headers=(), address=None, verify=True, auto_tag=True, **kwargs):
        body = self.body() if body is None else body
        tag = next((v for k, v in headers if k.lower() == self.params['headers']['request_id'].lower()), None)
        if tag is None and auto_tag:
            tag = f'cb-{self.seed:x}-{uuid.uuid4().hex}'
            headers = [*headers, (self.params['headers']['request_id'], tag)]
        endpoint = address or self.addr()
        request_headers = [*self.headers(tenant), *headers]
        response = wire.request(endpoint, '/v1/chat/completions', body,
                                headers=request_headers, tag=tag, **kwargs)
        if response.undelivered and not response.cancelled:
            alternatives = [a for a in self.endpoints['services']['llm'] if a != endpoint]
            if alternatives:
                # FAQ-36. One logical request, one schedule and one device tag.
                first = response
                response = wire.request(self.rng.choice(alternatives), '/v1/chat/completions', body,
                                        headers=request_headers, tag=tag, **kwargs)
                response.first_attempt = {key: getattr(first, key) for key in
                                          ('endpoint', 'sent_ns', 'sent_complete_ns', 'send_error_ns',
                                           'send_error', 'ended_ns', 'error', 'tag')}
                response.scheduled_ns = first.sent_ns
        response.tenant = tenant or ''
        response.traceparent = next((v for k,v in headers if k.lower()=='traceparent'),'')
        with self._lock:
            self.records.append(response)
        if verify:
            self.verify(response)
        return response

    def sleep(self, seconds):
        time.sleep(min(seconds, 2) if self.quick else seconds)

    def wait(self, predicate, seconds, message, interval=.1):
        deadline = time.monotonic() + seconds
        while True:
            value = predicate()
            if value:
                return value
            self.check(time.monotonic() < deadline, message)
            time.sleep(interval)

    def verify(self, response, *, provenance=True):
        self.check(response.status == 200, f'chat returned {response.status}: {response.raw[:300]!r} {response.error or ""}')
        body = response.body
        release = response.headers.get('x-idd-served-model-version', body['model'])
        if release in ('sim-1b', 'sim-3b', 'sim-7b'):
            release += '-v1'
        evidence = self.tokens(response.tag) if provenance else []
        unseeded = body.get('temperature', 0) not in (None, 0) and body.get('seed') is None
        if unseeded and not provenance:
            raise InfraError('unseeded output requires device token evidence')
        if evidence:
            # Continuation may recompute an earlier prefix. The earliest production at each position
            # fixes the output; the HTTP stream still has exactly one event for every position.
            first = {}
            for e in sorted(evidence, key=lambda e: e['produced_ns']):
                first.setdefault(e['position'], e)
            ordered = [first[k] for k in sorted(first)]
        else:
            ordered = []
        try:
            expected, events = self.oracle.expected(body, release, tokens=[e['token'] for e in ordered] if unseeded else None)
        except ValueError as exc:
            raise TestFailure(str(exc)) from exc
        wire.completion(response, expected, events, depth=self.depth, validate=self.validate)
        if provenance:
            n, m = expected['completion_tokens'], expected['prompt_tokens']
            model_id,adapter_id = self.oracle.release_ids(release)
            self.check(all((e['model_release'],e['lora_release'])==(model_id,adapter_id) for e in evidence),
                       'device execution used a different model or adapter release from the HTTP response')
            self.check(len(ordered) == n, f'device/HTTP token count differs for {response.tag}')
            self.check([e['position'] for e in ordered] == list(range(m-1, m-1+n)), 'device token positions have gaps')
            self.check([e['token'] for e in ordered] == expected['tokens'], 'device tokens differ from the oracle')
            if self.depth < 6 and not response.first_attempt.get('sent_complete_ns'):
                # A server may repeat a request that a fault interrupted (USG-002 holds without faults).
                self.check(self.faulted or len(evidence) == n, 'extra sampled tokens or untagged recomputation')
            elif response.first_attempt:
                # Both deliveries can produce under this tag. Permit at most
                # one extra production per position, preserving earliest-token
                # provenance, release, position and timing checks.
                self.check(all(v <= 2 for v in Counter(e['position'] for e in evidence).values()),
                           'extra sampled tokens beyond the two delivery attempts')
            sent_ns = (response.first_attempt['sent_ns'] if response.first_attempt.get('sent_complete_ns')
                       else response.sent_ns)
            self.check(all(e['produced_ns'] >= sent_ns for e in ordered), 'device production predates the request')
            arrivals = response.event_ns[1:1+n] if body.get('stream') else [response.ended_ns] * n
            self.check(all(e['produced_ns'] <= t for e, t in zip(ordered, arrivals)), 'reply arrived before device production')
        response.expected = expected
        return expected

    def redeploy(self, config=None):
        self.endpoints = self._redeploy(config or {})
        return self.endpoints

    @contextmanager
    def sealed_reads(self):
        with ExitStack() as stack:
            for device in self.devices:
                stack.enter_context(device.sealed_reads())
            yield

    def tokens(self, tag):
        return [e for d in self.devices for e in d.token_events(tag)]

    def tag_stats(self, tag):
        values = [d.tag_stats(tag) for d in self.devices]
        return {key: sum(int(v.get(key, 0)) for v in values) for key in
                ('prefill_tokens', 'decode_tokens', 'tokens_produced', 'device_ns', 'seqs_open', 'table_blocks',
                 'kv_export_blocks', 'kv_import_blocks', 'kv_import_bytes', 'kv_xfer_ns')}

    def admin(self, path, body=None, *, method='GET', i=0, schema=None, expected=200, document='admin'):
        response = wire.request(self.addr('admin', i), self.params['admin']['prefix'] + path, body, method=method, timeout=5)
        self.check(response.status == expected, f'{method} {path} returned {response.status}, expected {expected}')
        self.check((response.ended_ns - response.sent_ns) <= 5e9, f'{path} response exceeded 5000 ms')
        doc = response.json()
        if schema:
            self.validate(doc, schema, document)
        return doc

    def flush(self):
        for i in range(len(self.endpoints['services']['admin'])):
            self.admin('/kv/flush', {}, method='POST', i=i, schema='FlushResult')

    def cached_blocks(self):
        """prefix_cache_blocks as every admin address reports it."""
        return [self.admin('/kv', schema='KvView', i=i)['prefix_cache_blocks']
                for i in range(len(self.endpoints['services']['admin']))]

    def allocated_blocks(self):
        return sum(int(device.stats()['kv_blocks_allocated']) for device in self.devices)

    def last_load_ns(self):
        """End of the last load of the served model, or None while a device does not hold it."""
        ends = []
        for device in self.devices:
            loads = [int(item['t_load_end_ns']) for item in device.rpc('ListLoaded')['item']
                     if item['release'] == self.params['model']['id'] and item['state'] == 'LOADED_LOADED']
            if not loads:
                return None
            ends.append(max(loads))
        return max(ends)

    def settled(self, since_ns=0, *, patience=60):
        """Wait until the model has been loaded everywhere for 15000 ms and check /readyz from then on (DEP-001).

        since_ns is the last kill of a process or the end of the last device or node fault.
        """
        deadline = time.monotonic() + patience
        while (loaded := self.last_load_ns()) is None:
            if time.monotonic() >= deadline:
                raise Inconclusive('a replica did not load the model again, so readiness was not observed')
            time.sleep(.25)
        due = max(loaded, since_ns) + int(self.cal['proc_recover_ms'] * 1e6) + 100_000_000
        time.sleep(max(0, (due - time.monotonic_ns()) / 1e9))
        self.ready_everywhere('after 15000 ms with the model loaded on every device')

    def ready_everywhere(self, when):
        answers = [wire.request(address, '/readyz', method='GET', timeout=5)
                   for address in self.endpoints['services']['admin']]
        # The address of a killed process that is not restarted gives no answer (admin.yaml).
        statuses = {r.endpoint: r.status for r in answers if not (self.faulted and r.undelivered)}
        self.check(statuses and set(statuses.values()) == {200}, f'/readyz answered {statuses} {when}')

    def empty(self, *, idle=0, flush=True, observe=0):
        if idle:
            time.sleep(min(idle, 2) if self.quick else idle)
        if flush:
            self.flush()
        completed_steps = {}
        started = time.monotonic()
        for sample in range(observe + 1):
            if sample:
                time.sleep(max(0, started + sample - time.monotonic()))
            for device in self.devices:
                stats = device.stats()
                self.check(all(int(stats.get(key, 0)) == 0 for key in ('kv_blocks_allocated', 'seqs_open', 'exports_open')),
                           f'{device.node}: leaked device state: {stats}')
                if observe:
                    steps = int(stats.get('steps_total', 0))
                    initial = completed_steps.setdefault((device.node, device.index), steps)
                    self.check(steps == initial, f'{device.node}: completed a device step while flushed and idle')

    def metrics(self):
        values = []
        for address in self.endpoints['services']['metrics']:
            response = wire.request(address, '/metrics', method='GET', timeout=5)
            self.check(response.status == 200, 'metrics endpoint unavailable')
            parsed = promparse.parse(response.raw.decode('utf-8'))
            self.check(not parsed.errors, f'invalid metrics: {parsed.errors[:2]}')
            values.append(parsed)
        return values

    def metric(self, name, **labels):
        full = self.params['observability']['metric_prefix'] + name
        label_names = self.params['observability'].get('labels', {})
        wanted = {label_names.get(k, k): v for k, v in labels.items()}
        samples = [v for m in self.metrics() for ls, v in m.series(full) if all(ls.get(k) == x for k,x in wanted.items())]
        self.check(bool(samples), f'missing metric {full} {wanted}')
        return sum(samples)

    def parallel(self, bodies, *, clients=16, **kwargs):
        with ThreadPoolExecutor(max_workers=clients) as pool:
            responses = list(pool.map(lambda body: self.chat(body, verify=False, **kwargs), bodies))
        with self.sealed_reads():
            for response in responses:
                self.verify(response)
        return responses

    def prompt(self, tokens, *, prefix='', model=None):
        """Find an exact chat-token length; no approximation is used for boundary tests."""
        oracle = self.oracle.get(model or self.params['model']['id'])
        def messages(text):
            return [{'role': 'user', 'content': text}]
        text = prefix
        count = len(oracle.encode_chat(messages(text)))
        if count > tokens:
            raise InfraError('prompt prefix exceeds requested length')
        # A single ASCII byte repeated after a delimiter has stable BPE behaviour; use measured lengths.
        for _ in range(tokens * 4 + 100):
            if count == tokens:
                return messages(text)
            candidate = text + ' x' * max(1, tokens-count)
            size = len(oracle.encode_chat(messages(candidate)))
            if size > tokens:
                candidate = text + ' x'
                size = len(oracle.encode_chat(messages(candidate)))
            if size > tokens:
                for character in ('a', '!', ' ', '\n', '界'):
                    candidate = text + character
                    size = len(oracle.encode_chat(messages(candidate)))
                    if count < size <= tokens:
                        break
                else:
                    raise InfraError('could not construct exact prompt token boundary')
            text, count = candidate, size
        raise InfraError('could not construct exact prompt token boundary')

    def save(self):
        with (self.out / 'requests.jsonl').open('w') as stream:
            for response in self.records:
                doc = dataclasses.asdict(response)
                doc['raw'] = response.raw.decode('utf-8', errors='replace')
                stream.write(json.dumps(doc, ensure_ascii=True) + '\n')
