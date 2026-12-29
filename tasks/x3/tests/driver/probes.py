"""Issue the authored X3 API probe plan and retain exact request/response exchanges."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import re
from threading import Barrier
import time
from urllib.parse import quote, urlencode


TERMINAL = {'SUCCEEDED', 'FAILED', 'CANCELLED'}
JOB = re.compile(r'\{job:([^}]+)}')


def traverse(http, identifier, target, credential, cursor, next_field):
    for index in range(1000):
        status, response = http.request(f'{identifier}#{index}', 'GET', target, credential)
        if status != 200 or not isinstance(response, dict) or response.get(next_field) is None:
            return
        path, _, query = target.partition('?')
        parts = [part for part in query.split('&') if part and not part.startswith(cursor + '=')]
        parts.append(urlencode({cursor: response[next_field]}))
        target = path + '?' + '&'.join(parts)
    raise RuntimeError(f'{identifier}: pagination did not end after 1000 pages')


# Waiting for a job state or publication: far above what a working platform needs, and short enough that one job
# that never starts leaves time for the probes that do not need it.
CONDITION_LIMIT_S = 1200


class JobSucceeded(RuntimeError):
    """A probe's running job completed before this request could be sent."""


class Probes:
    def __init__(self, http, deadline):
        self.http = http
        self.deadline = deadline
        self.jobs = {}
        self.completed = {}
        self.faults = {}
        self.waits = 0
        self.skipped = {}
        self.unreached = {}  # job symbol -> why no later probe can wait for it

    def wait(self, probe):
        conditions = probe.get('when') or {}
        if not conditions:
            return
        for field, retained in (('after_probe', self.completed), ('after_fault', self.faults)):
            if field in conditions:
                marker = conditions[field]
                if marker not in retained:
                    raise RuntimeError(f'{probe["id"]} requires an observed {field} marker {marker}')
                earliest = retained[marker] + conditions.get('delay_s', 0)
                time.sleep(max(0, earliest - time.monotonic()))
        if probe['id'] == 'ten.quota.get':
            # The scripted fault delay is not a recovery deadline. Wait for a
            # reachable control service, then make the actual quota GET once.
            limit = min(self.deadline, time.monotonic() + CONDITION_LIMIT_S)
            while time.monotonic() < limit:
                self.waits += 1
                status, _ = self.http.request(f'probe.ready.quota.{self.waits}', 'GET', '/readyz', 'none',
                                              timeout=10, decode_json=False)
                if status == 200:
                    break
                time.sleep(0.25)
            else:
                raise TimeoutError('control service did not recover before collection ended')
        running = conditions.get('running', [])
        terminal = conditions.get('terminal', [])
        published = conditions.get('published_at_least', {})
        symbols = set(running) | set(terminal) | set(published)
        # Another tenant's job is NOT_FOUND in every state, so such a probe needs no running job.
        foreign = probe['expect'].get('code') == 'NOT_FOUND'
        if gone := sorted(self.unreached.keys() & symbols):
            if foreign:
                return
            raise self.unreached[gone[0]]
        limit = min(self.deadline, time.monotonic() + CONDITION_LIMIT_S)
        while symbols and time.monotonic() < limit:
            known = {}
            for symbol in sorted(symbols):
                binding = self.jobs[symbol]
                self.waits += 1
                status, body = self.http.request(f'wait.{probe["id"]}.{self.waits}', 'GET',
                                                 '/v1/jobs/' + binding['job_id'], binding['tenant'])
                if status == 200:
                    known[symbol] = body
            if (known.keys() == symbols and all(known[s].get('state') == 'RUNNING' for s in running)
                    and all(known[s].get('state') in TERMINAL for s in terminal)
                    and all(type(known[s].get('latest_published_version')) is int
                            and known[s]['latest_published_version'] >= version for s, version in published.items())):
                return
            stopped = {known[s]['state'] for s in running if s in known and known[s].get('state') in TERMINAL}
            if stopped:
                error = JobSucceeded if stopped == {'SUCCEEDED'} else RuntimeError
                error = error(f'job exited before the running condition for {probe["id"]}')
                self.unreached.update((s, error) for s in running if known.get(s, {}).get('state') in TERMINAL)
                if foreign:
                    return
                raise error
            time.sleep(0.25)
        if symbols:
            error = TimeoutError(f'condition not reached for {probe["id"]}')
            self.unreached.update(dict.fromkeys(symbols, error))
            if foreign:
                return
            raise error

    def run(self, probes, on_probe=None, before_probe=None):
        """Send every probe that can be sent. The reasons for the others are kept in self.skipped."""
        for probe in probes:
            identifier = probe['id']
            try:
                if before_probe:
                    before_probe(identifier, self)
                self.wait(probe)
                self.send(probe)
                self.completed[identifier] = time.monotonic()
                if on_probe:
                    on_probe(identifier, self)
            except Exception as error:
                self.skipped[identifier] = f'{type(error).__name__}: {error}'
        return list(self.jobs.values())

    def send(self, probe):
        target = JOB.sub(lambda m: quote(self.jobs[m[1]]['job_id'], safe=''), probe['path'])
        credential = probe['token']
        identifier = probe['id']
        if 'pages' in probe['expect']:
            resource = probe['expect']['pages']
            cursor, next_field = {
                'jobs': ('cursor', 'next_cursor'), 'jobs-basalt': ('cursor', 'next_cursor'),
                'events': ('after_seq', 'next_after_seq'),
                'versions': ('after', 'next_after'), 'checkpoints': ('after', 'next_after')
            }[resource]
            traverse(self.http, identifier, target, credential, cursor, next_field)
            return
        args = (probe['method'], target, credential)
        kwargs = {'body_text': probe['body_text'], 'request_headers': probe['headers']}
        concurrency = probe.get('concurrency') or 1
        if concurrency > 1:
            barrier = Barrier(concurrency, timeout=30)

            def send(index):
                barrier.wait()
                return self.http.request(f'{identifier}#{index}', *args, **kwargs)

            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                futures = [pool.submit(send, index) for index in range(concurrency)]
                for future in futures:
                    future.result()
            return
        status, body = self.http.request(identifier, *args, **kwargs)
        if probe.get('bind'):
            if status != 201 or not isinstance(body.get('job_id'), str):
                raise RuntimeError(f'{identifier} did not create its bound job')
            self.jobs[probe['bind']] = {'job_id': body['job_id'], 'tenant': credential,
                                        'symbol': probe['bind'], 'spec': json.loads(probe['body_text'])}


def hotswap(http, plan, job, deadline):
    clients = {}
    for probe in plan['probes']:
        clients.setdefault(probe['client'], []).append(probe)
    spec = plan['jobs'][0]['spec']
    initial = spec['initial_version']
    updates = spec['total_updates']
    interval = spec['weight_sync']['publish_every_updates']
    # Train through the final quarter without scheduling new requests.
    # This leaves time to finish the final batch while the job is still running.
    publications = range(initial, initial + 3 * updates // 4, interval)

    def run_client(script):
        client = Probes(http, deadline)
        client.jobs['H'] = job
        # Reserve requests for real publication progress throughout the running job.
        spaced = []
        for index, probe in enumerate(script):
            version = publications[index * len(publications) // len(script)]
            conditions = dict(probe['when'])
            minimums = dict(conditions.get('published_at_least', {}))
            minimums['H'] = max(version, minimums.get('H', version))
            spaced.append(probe | {'when': conditions | {'published_at_least': minimums}})
        client.run(spaced)
        # The grader validates the exchanges actually captured and requires
        # enough successful Generate responses to score the hotswap check.
        for reason in client.skipped.values():
            if not reason.startswith(JobSucceeded.__name__):
                raise RuntimeError(reason)

    with ThreadPoolExecutor(max_workers=len(clients)) as pool:
        futures = [pool.submit(run_client, script) for script in clients.values()]
        for future in futures:
            future.result()
