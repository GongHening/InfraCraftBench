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

from native_grader.context import InfraError, TestFailure, Inconclusive
from native_grader import promparse
from native_grader.f2 import wire

CHAT = '/v1/chat/completions'
SECOND = 1_000_000_000


class InferenceContext:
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
        self.faults = []   # [begin, end] of each replica fault and planned restart, on the clock of the device logs
        self.missing_admin = set()  # addresses of processes killed and not restarted
        self.rng = random.Random(seed)
        self._lock = threading.RLock()
        self.documents = {name: yaml.safe_load((self.pkg / f'task/interfaces/{name}.yaml').read_text())
                          for name in ('openai-subset', 'admin')}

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
            self.notes.setdefault('requirement_results', {})[requirement] = {
                'status': 'PASS' if passed else 'FAIL', 'detail': detail}

    # ---- requests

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
        if tenant is None:
            return []
        return [('Authorization', 'Bearer ' + self.cluster.tenants[tenant]['api_key'])]

    def new_tag(self):
        return f'cb-{self.seed:x}-{uuid.uuid4().hex}'

    def chat(self, body=None, *, tenant='bench', headers=(), address=None, verify=True, auto_tag=True,
             wait_ms=120_000, **kwargs):
        """Send a chat completion request to a random address, or to the one that the test has chosen.

        A request at a random address that could not be delivered is sent once more to another address, under the same
        tag (openai-subset.md Section 20)."""
        body = self.body() if body is None else body
        name = self.params['headers']['request_id']
        tag = next((v for k, v in headers if k.lower() == name.lower()), None)
        if tag is None and auto_tag:
            tag = self.new_tag()
            headers = [*headers, (name, tag)]
        headers = [*self.headers(tenant), *headers]
        endpoint = address or self.addr()
        response = wire.request(endpoint, CHAT, body, headers=headers, tag=tag, **kwargs)
        others = [a for a in self.endpoints['services']['llm'] if a != endpoint]
        if response.undelivered and not response.cancelled and address is None and others:
            first = response
            response = wire.request(self.rng.choice(others), CHAT, body, headers=headers, tag=tag, **kwargs)
            response.first_attempt = {key: getattr(first, key) for key in
                                      ('endpoint', 'sent_ns', 'sent_complete_ns', 'send_error_ns',
                                       'send_error', 'ended_ns', 'error', 'tag')}
            response.scheduled_ns = first.sent_ns
        response.tenant, response.wait_ms = tenant or '', wait_ms
        with self._lock:
            self.records.append(response)
        if verify:
            self.verify(response)
        return response

    def parallel(self, bodies, *, clients=16, **kwargs):
        with ThreadPoolExecutor(max_workers=clients) as pool:
            responses = list(pool.map(lambda body: self.chat(body, verify=False, **kwargs), bodies))
        self.verify_many(responses)
        return responses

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

    # ---- responses

    def disturbed(self, response):
        """The request was in flight during a replica fault or a planned restart."""
        return any(begin <= response.ended_ns and (end is None or response.initial_sent_ns <= end)
                   for begin, end in self.faults)

    def verify_many(self, responses):
        """Verify the responses of a load that has ended, with one reading of the device logs."""
        responses = list(responses)
        produced = self.produced([response.tag for response in responses])
        for response in responses:
            self.verify(response, evidence=produced[response.tag])

    def verify(self, response, *, evidence=None):
        """A response of the contract: complete, in time, equal to the oracle's and to what the devices produced for it."""
        self.check(response.status == 200, f'chat returned {response.status}: {response.raw[:300]!r} {response.error or ""}')
        # Open-loop replay also enforces the common drain deadline.
        self.check(response.ended_ns - response.arrived_ns <= response.wait_ms * 1_000_000,
                   f'chat response took more than {response.wait_ms} ms')
        body = response.body
        evidence = self.tokens(response.tag) if evidence is None else evidence
        # The earliest production at a position counts, whatever was repeated after it.
        first = {}
        for event in sorted(evidence, key=lambda event: event['produced_ns']):
            first.setdefault(event['position'], event)
        ordered = [first[position] for position in sorted(first)]
        unseeded = body.get('temperature') not in (None, 0) and body.get('seed') is None
        try:
            expected, events = self.oracle.expected(body, tokens=[e['token'] for e in ordered] if unseeded else None)
        except ValueError as exc:
            raise TestFailure(str(exc)) from exc
        wire.completion(response, expected, events, validate=self.validate)
        n, m = expected['completion_tokens'], expected['prompt_tokens']
        model = self.oracle.model_id(body['model'])
        self.check(all((e['model_release'], e['lora_release']) == (model, 0) for e in evidence),
                   'the device ran another model than the one of the response')
        self.check(len(ordered) == n, f'device/HTTP token count differs for {response.tag}')
        self.check([e['position'] for e in ordered] == list(range(m-1, m-1+n)), 'device token positions have gaps')
        self.check([e['token'] for e in ordered] == expected['tokens'], 'device tokens differ from the oracle')
        if not self.disturbed(response):
            # Two deliveries of one request can both produce under its tag.
            deliveries = 2 if response.first_attempt.get('sent_complete_ns') else 1
            self.check(all(count <= deliveries for count in Counter(e['position'] for e in evidence).values()),
                       'extra sampled tokens or untagged recomputation')
        earliest = response.initial_sent_ns if response.first_attempt.get('sent_complete_ns') else response.sent_ns
        self.check(all(e['produced_ns'] >= earliest for e in ordered), 'device production predates the request')
        arrivals = response.event_ns[1:1+n] if body.get('stream') else [response.ended_ns] * n
        self.check(len(arrivals) == n and all(e['produced_ns'] <= t for e, t in zip(ordered, arrivals)),
                   'reply arrived before device production')
        response.expected = expected
        return expected

    # ---- devices

    @contextmanager
    def sealed_reads(self):
        with ExitStack() as stack:
            for device in self.devices:
                stack.enter_context(device.sealed_reads())
            yield

    def tag_stats(self, tag):
        values = [d.tag_stats(tag) for d in self.devices]
        return {key: sum(int(v.get(key, 0)) for v in values) for key in
                ('steps', 'prefill_tokens', 'decode_tokens', 'tokens_produced', 'device_ns', 'seqs_open', 'table_blocks',
                 'kv_export_blocks', 'kv_import_blocks', 'kv_import_bytes', 'kv_xfer_ns')}

    def produced(self, tags):
        """The tokens that the devices have produced under each of the tags, in the order of their production."""
        tokens = {tag: [] for tag in tags}
        if tokens:
            for device in self.devices:
                for tag, events in device.token_events(tokens).items():
                    tokens[tag].extend(events)
        for events in tokens.values():
            events.sort(key=lambda event: event['produced_ns'])
        return tokens

    def tokens(self, tag):
        return self.produced([tag])[tag]

    def charged(self, tags, field='device_ns'):
        """The sum of one field of the accounting over the tags, for each device."""
        tags = list(tags)
        return [sum(int(row[field]) for row in device.tag_stats(tags)) for device in self.devices]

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

    def empty(self, *, idle=0, flush=True, observe=0):
        """After a flush without a request in flight, no device holds anything; for `observe` seconds none starts a Step."""
        if idle:
            self.sleep(idle)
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

    def at_rest(self):
        """With no request in flight, no device has an open sequence or a block that the prefix cache does not count (REQ-F2-KV-003)."""
        for device in self.devices:
            opened = int(device.stats()['seqs_open'])
            self.check(opened == 0, f'{device.node}: {opened} open sequences with no request in flight')
        deadline = time.monotonic() + 2     # an answer of the admin service may be as old as a quiescent window allows
        while (held := self.allocated_blocks()) > (counted := min(self.cached_blocks())):
            self.check(time.monotonic() < deadline,
                       f'the devices hold {held} blocks with no request in flight, and the prefix cache counts {counted}')
            time.sleep(.1)

    # ---- the other services

    def redeploy(self, config=None):
        self.endpoints = self._redeploy(config or {})
        return self.endpoints

    def admin(self, path, body=None, *, method='GET', i=0, schema=None, expected=200, document='admin'):
        response = wire.request(self.addr('admin', i), self.params['admin']['prefix'] + path, body, method=method, timeout=5)
        self.check(response.status == expected and not response.error,
                   f'{method} {path} returned {response.status} {response.error or ""}')
        self.check(response.ended_ns - response.arrived_ns <= 5 * SECOND, f'{path} response exceeded 5000 ms')
        doc = response.json()
        if schema:
            self.validate(doc, schema, document)
        return doc

    def flush(self):
        """Flush the prefix cache at every admin address; return the answers."""
        return [self.admin('/kv/flush', {}, method='POST', i=i, schema='FlushResult')
                for i in range(len(self.endpoints['services']['admin']))]

    def cached_blocks(self):
        """prefix_cache_blocks as every admin address reports it."""
        return [self.admin('/kv', schema='KvView', i=i)['prefix_cache_blocks']
                for i in range(len(self.endpoints['services']['admin']))]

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
        statuses = {r.endpoint: r.status for r in answers if not (r.undelivered and r.endpoint in self.missing_admin)}
        self.check(statuses and set(statuses.values()) == {200}, f'/readyz answered {statuses} {when}')

    def metrics(self):
        values = []
        for address in self.endpoints['services']['metrics']:
            response = wire.request(address, '/metrics', method='GET', timeout=5)
            self.check(response.status == 200 and not response.error, 'metrics endpoint unavailable')
            self.check(response.ended_ns - response.arrived_ns <= 5 * SECOND, 'metrics response exceeded 5000 ms')
            try:
                text = response.raw.decode('utf-8')
            except UnicodeError as exc:
                raise TestFailure(f'metrics are not UTF-8: {exc}') from exc
            parsed = promparse.parse(text)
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
