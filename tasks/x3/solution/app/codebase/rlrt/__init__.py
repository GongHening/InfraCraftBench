"""Runtime services for the immutable rollout and trainer scripts."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class TrainerContext:
    job_id: str
    attempt_id: str
    seed: int
    initial_version: int
    total_updates: int
    max_staleness: int


@dataclass(frozen=True)
class RolloutContext:
    worker_id: str
    node: str


@dataclass(frozen=True)
class GroupTask:
    job_id: str
    seed: int
    position: int
    prompt_id: int
    version: int
    sample_keys: tuple
    kind: str = field(default="group")


@dataclass(frozen=True)
class ProbeTask:
    job_id: str
    seed: int
    request_id: str
    prompt_id: int
    version: int
    sample_index: int
    sample_key: int
    kind: str = field(default="probe")


import base64
import http.client
import json
import os
import time
import uuid
from pathlib import Path

from .session import Span, canonical, export, rpc
from .storage import ObjectStore, StorageError, request


_worker = _task = _session = _context = _group_span = _update_span = None
_call_spans = []
_outcomes = {}
# Let a billed response reach its connection reset before starting retry backoff.
REWARD_TIMEOUT_S = 5


def rollout_context():
    global _worker
    _worker = {'worker': os.environ['RLPOST_SLOT'], 'session': uuid.uuid4().hex}
    rpc('worker_start', **_worker)
    return RolloutContext(_worker['worker'], os.environ['RLPOST_NODE'])


def next_task():
    global _session, _task, _group_span, _call_spans, _outcomes
    from prompts import PromptStream
    from sampler import sample_key
    while True:
        reply = rpc('worker_next', **_worker)
        if reply is not None:
            break
        time.sleep(0.04)
    _session, _task = reply['session'], reply['task']
    spec = _session['spec']; seed, job_id, version = spec['seed'], _session['job_id'], _task['version']
    if _task['kind'] == 'probe':
        prompt, index = _task['prompt_id'], _task['sample_index']
        return ProbeTask(job_id, seed, _task['request_id'], prompt, version, index, sample_key(seed, prompt, version, index))
    count = _session['prompt_count']
    stream_key = seed, count
    if getattr(next_task, 'stream_key', None) != stream_key:
        next_task.stream_key, next_task.stream = stream_key, PromptStream(seed, count)
    position = _task['position']; prompt = next_task.stream.prompt_at(position)
    _group_span = Span('rlpost.rollout.group', {'rlpost.job_id': job_id, 'rlpost.tenant': _session['tenant']['name'],
        'rlpost.worker_id': _worker['worker'], 'rlpost.position': position, 'rlpost.prompt_id': prompt, 'rlpost.policy_version': version})
    _call_spans, _outcomes = [], {}
    return GroupTask(job_id, seed, position, prompt, version, tuple(sample_key(seed, prompt, version, i) for i in range(8)))


def load_policy(job_id, version):
    store = ObjectStore(_session['ostore_url'], _session['tenant'])
    return store.load(job_id, version, _task['manifest_sha256'])


def reward(task, sample_index, completion_tokens, key):
    from records import encode_tokens
    body = canonical({'schema': 'reward-v1', 'job_id': task.job_id, 'prompt_id': task.prompt_id,
                      'completion_tokens_b64': encode_tokens(completion_tokens)})
    headers = {'Authorization': 'Bearer ' + _session['tenant']['reward_credential'], 'Content-Type': 'application/json', 'Idempotency-Key': key}
    attempt = 0
    while True:
        attempt += 1
        span = Span('rlpost.reward.call', {'rlpost.reward_key': key, 'rlpost.attempt': attempt}, parent=_group_span)
        headers['traceparent'] = f'00-{span.trace_id}-{span.span_id}-01'
        try:
            status, meta, raw = request(_session['reward_url'] + '/v1/reward', 'POST', body, headers,
                                        timeout=REWARD_TIMEOUT_S)
        except (OSError, http.client.HTTPException):
            status, meta, reply, outcome = 0, {}, None, 'transport_error'
        else:
            reply = json.loads(raw)
            if status == 200:
                outcome = 'ok'
            else:
                outcome = 'retryable_error' if reply['error']['retryable'] else 'fatal_error'
        span.attributes['http.response.status_code'] = status
        _call_spans.append(span.finish()); _outcomes[outcome] = _outcomes.get(outcome, 0) + 1
        if outcome == 'ok':
            return bytes.fromhex(reply['reward_f32_hex'])
        if outcome == 'fatal_error':
            export(_session['otlp_traces_url'], [*_call_spans, _group_span.finish()])
            rpc('worker_fatal', **_worker, job_id=task.job_id, outcomes=_outcomes)
            raise RuntimeError('REWARD_FAILED')
        delay = min(2, 0.1 * 2 ** min(attempt-1, 5))
        retry_after = meta.get('retry-after', '')
        time.sleep(max(delay, int(retry_after) if retry_after.isdigit() else 0))


def submit_group(task, record):
    export(_session['otlp_traces_url'], [*_call_spans, _group_span.finish()])
    rpc('worker_done', **_worker, job_id=task.job_id, position=task.position, version=task.version,
        record=base64.b64encode(record).decode(), link=_group_span.link(), outcomes=_outcomes)


def complete_probe(task, response):
    rpc('probe_done', **_worker, job_id=task.job_id, request_id=task.request_id, response=base64.b64encode(response).decode())


def trainer_context():
    global _session, _context
    _context = {'job_id': os.environ['RLPOST_JOB_ID'], 'attempt_id': os.environ['RLPOST_ATTEMPT']}
    _session = rpc('trainer_info', **_context)
    spec = _session['spec']
    return TrainerContext(**_context, seed=spec['seed'], initial_version=spec['initial_version'], total_updates=spec['total_updates'],
                          max_staleness=spec['max_staleness']['versions'])


def _store():
    return ObjectStore(_session['ostore_url'], _session['tenant'])


def _publish(version, state, before):
    from state import tensor_digest
    job = _context['job_id']
    if before.get('version'):
        if tensor_digest(state.model.state_dict()) != before['version']['param_sha256']:
            raise ValueError('recomputed weights diverged')
        return
    span = Span('rlpost.weights.publish', {'rlpost.job_id': job, 'rlpost.policy_version': version}, parent=_update_span)
    item, etag, keys = _store().publish(job, version, state.weights(), before['last_etag'])
    rpc('published', **_context, item=item, etag=etag, keys=keys)
    export(_session['otlp_traces_url'], [span.finish()])


def restore(state):
    start = 0; store = _store()
    for item in rpc('checkpoints', **_context):
        try:
            start = store.restore(_context['job_id'], item, state)
            break
        except (StorageError, ValueError, KeyError) as error:
            if isinstance(error, StorageError) and error.status not in (404, 412):
                raise
    if start == 0:
        initial = _session['spec']['initial_version']
        _publish(initial, state, rpc('boundary', **_context, version=initial))
    rpc('restored', **_context, updates=start)
    return start


def next_batch(update):
    global _update_span
    while True:
        rows = rpc('batch', **_context, update=update)
        if rows is not None:
            break
        time.sleep(0.04)
    _update_span = Span('rlpost.trainer.update', {'rlpost.job_id': _context['job_id'], 'rlpost.update_index': update,
        'rlpost.policy_version': _session['spec']['initial_version']+update+1}, links=[r['link'] for r in rows])
    return [base64.b64decode(r['record'], validate=True) for r in rows]


def commit_update(update, version, state):
    spec = _session['spec']; applied = update+1; final = applied == spec['total_updates']
    before = rpc('boundary', **_context, version=version)
    if final or applied % spec['weight_sync']['publish_every_updates'] == 0:
        _publish(version, state, before)
    if (final or applied % spec['checkpoint']['interval_updates'] == 0) and not before['checkpoint']:
        platform = rpc('checkpoint_state', **_context, version=version)
        raw = canonical(platform['snapshot'])
        size = 4194304
        members = {f'state-{i//size:04d}': raw[i:i+size] for i in range(0, len(raw), size)}
        item, keys = _store().checkpoint(_context['job_id'], version, applied, platform['created_at_ms'], state.capture(applied,version), members)
        rpc('checkpointed', **_context, item=item, keys=keys)
    rpc('committed', **_context, updates=applied)
    export(_session['otlp_traces_url'], [_update_span.finish()])


def should_stop():
    return rpc('stopping', **_context)


def finish(state):
    rpc('finished', **_context)
