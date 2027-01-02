// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Native rlpost v1 JavaScript SDK (Node 20, ESM).
// task/interfaces/sdk.md v1 is normative. Native fetch client, no dependencies.
import { randomUUID } from 'node:crypto';

export const SDK_VERSION = '1.0.0-dev';

const INTEGER_FIELDS = new Set(['seed', 'initial_version', 'total_updates', 'versions', 'publish_every_updates',
  'rollout_workers', 'interval_updates', 'keep_last', 'max_samples', 'prompt_id', 'sample_index', 'version', 'limit',
  'after', 'after_seq', 'max_active_jobs', 'max_rollout_workers', 'max_buffered_samples', 'max_inflight_generate',
  'prefetch_groups']);
const OPERATIONS = {
  submit: ['job', 'idempotency_key'], get_job: ['job_id'], list_jobs: ['cursor', 'limit', 'all_pages'],
  cancel: ['job_id'], resume: ['job_id'], versions: ['job_id', 'after', 'limit', 'all_pages'],
  checkpoints: ['job_id', 'after', 'limit', 'all_pages'], events: ['job_id', 'after_seq', 'limit', 'all_pages'],
  generate: ['job_id', 'version', 'prompt_id', 'sample_index'], quota_get: ['tenant'], quota_set: ['tenant', 'quota'],
};
const REQUIRED = {
  submit: ['job'], get_job: ['job_id'], cancel: ['job_id'], resume: ['job_id'], versions: ['job_id'],
  checkpoints: ['job_id'], events: ['job_id'], generate: ['job_id', 'version', 'prompt_id', 'sample_index'],
  quota_get: ['tenant'], quota_set: ['tenant', 'quota'],
};
const PAGES = {
  list_jobs: ['cursor', 'next_cursor'], versions: ['after', 'next_after'], checkpoints: ['after', 'next_after'],
  events: ['after_seq', 'next_after_seq'],
};

export class SDKError extends Error {
  constructor(code, retryable, attempts, httpStatus = 0) {
    super(code);
    this.code = code;
    this.retryable = retryable;
    this.attempts = attempts;
    this.httpStatus = httpStatus;
  }
}

function toWire(value, key = '') {
  if (Array.isArray(value)) return value.map((item) => toWire(item, key));
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, toWire(v, k)]));
  }
  if (INTEGER_FIELDS.has(key) && typeof value === 'string' && /^-?\d+$/.test(value)) return BigInt(value);
  return value;
}

// Node 20's JSON.parse converts all numbers to binary64. Validate the JSON grammar
// before preserving integral tokens as decimal strings for the SDK frame protocol.
function decodeResponse(text) {
  JSON.parse(text);
  const tokens = /"(?:\\[\s\S]|[^"\\])*"|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/g;
  return JSON.parse(text.replace(tokens, (token) => /^-?\d+$/.test(token) ? JSON.stringify(token) : token));
}

function encodeBody(value) {
  if (typeof value === 'bigint') return value.toString();
  if (Array.isArray(value)) return `[${value.map(encodeBody).join(',')}]`;
  if (value !== null && typeof value === 'object') {
    return `{${Object.entries(value).map(([k, v]) => `${JSON.stringify(k)}:${encodeBody(v)}`).join(',')}}`;
  }
  return JSON.stringify(value);
}

export class Client {
  constructor(config) {
    const allowed = new Set(['base_url', 'token', 'timeout_ms', 'max_retries', 'backoff_base_ms', 'backoff_max_ms']);
    if (config === null || typeof config !== 'object' || Object.keys(config).some((k) => !allowed.has(k))
        || typeof config.base_url !== 'string' || typeof config.token !== 'string') {
      throw new SDKError('INVALID_ARGUMENT', false, 0);
    }
    this.config = { timeout_ms: 5000, max_retries: 3, backoff_base_ms: 100, backoff_max_ms: 2000, ...config };
    for (const key of ['timeout_ms', 'max_retries', 'backoff_base_ms', 'backoff_max_ms']) {
      if (!Number.isInteger(this.config[key]) || this.config[key] < 0) throw new SDKError('INVALID_ARGUMENT', false, 0);
    }
    if (this.config.timeout_ms === 0 || this.config.max_retries > 10) throw new SDKError('INVALID_ARGUMENT', false, 0);
    if (!URL.canParse(this.config.base_url)) throw new SDKError('INVALID_ARGUMENT', false, 0);
    const target = new URL(this.config.base_url);
    if (!['http:', 'https:'].includes(target.protocol) || target.search || target.hash) {
      throw new SDKError('INVALID_ARGUMENT', false, 0);
    }
    this.base = this.config.base_url.replace(/\/+$/, '');
  }

  async request(method, path, body, idempotencyKey) {
    const c = this.config;
    const payload = body === undefined ? undefined : encodeBody(body);
    for (let attempt = 1; ; attempt += 1) {
      let code;
      let retryable;
      let status = 0;
      let retryAfter = 0;
      try {
        const headers = { Authorization: `Bearer ${c.token}`, Accept: 'application/json' };
        if (body !== undefined) headers['Content-Type'] = 'application/json';
        if (idempotencyKey) headers['Idempotency-Key'] = idempotencyKey;
        const response = await fetch(this.base + path, {
          method, headers, redirect: 'manual', signal: AbortSignal.timeout(c.timeout_ms),
          body: payload,
        });
        status = response.status;
        const wait = response.headers.get('Retry-After');
        if (wait && /^\d+$/.test(wait)) retryAfter = Number(wait) * 1000;
        const text = await response.text();
        let value;
        try {
          value = decodeResponse(text);
        } catch {
          throw new SDKError('PROTOCOL', false, attempt, status);
        }
        if (status >= 200 && status < 300) return [value, attempt, status];
        const error = value && value.error;
        if (!error || typeof error.code !== 'string' || typeof error.retryable !== 'boolean') {
          throw new SDKError('PROTOCOL', false, attempt, status);
        }
        code = error.code;
        retryable = error.retryable;
      } catch (e) {
        if (e instanceof SDKError) throw e;
        code = e && (e.name === 'TimeoutError' || e.name === 'AbortError') ? 'TIMEOUT' : 'CONNECTION';
        retryable = true;
        status = 0;
      }
      if (!retryable || attempt > c.max_retries) throw new SDKError(code, retryable, attempt, status);
      const delay = Math.min(c.backoff_max_ms, c.backoff_base_ms * 2 ** (attempt - 1));
      await new Promise((resolve) => { setTimeout(resolve, Math.max(delay, retryAfter)); });
    }
  }

  async call(op, args) {
    if (!Object.hasOwn(OPERATIONS, op) || Object.keys(args).some((k) => !OPERATIONS[op].includes(k))
        || (REQUIRED[op] || []).some((k) => !(k in args))) {
      throw new SDKError('INVALID_ARGUMENT', false, 0);
    }
    const wire = toWire(args);
    const job = encodeURIComponent(String(wire.job_id ?? ''));
    const tenant = encodeURIComponent(String(wire.tenant ?? ''));
    if (op === 'submit') return this.request('POST', '/v1/jobs', wire.job, wire.idempotency_key || randomUUID());
    if (op === 'get_job') return this.request('GET', `/v1/jobs/${job}`);
    if (op === 'cancel' || op === 'resume') return this.request('POST', `/v1/jobs/${job}/${op}`, {});
    if (op === 'generate') {
      const body = { version: wire.version, prompt_id: wire.prompt_id, sample_index: wire.sample_index };
      return this.request('POST', `/v1/jobs/${job}/generate`, body);
    }
    if (op === 'quota_get') return this.request('GET', `/v1/admin/tenants/${tenant}/quota`);
    if (op === 'quota_set') return this.request('PUT', `/v1/admin/tenants/${tenant}/quota`, wire.quota);
    const [cursorName, nextName] = PAGES[op];
    const path = op === 'list_jobs' ? '/v1/jobs' : `/v1/jobs/${job}/${op}`;
    const query = new URLSearchParams();
    for (const key of [cursorName, 'limit']) if (key in wire) query.set(key, String(wire[key]));
    const items = [];
    const seen = new Set(query.has(cursorName) ? [query.get(cursorName)] : []);
    let total = 0;
    for (;;) {
      const suffix = query.toString();
      let result;
      try {
        result = await this.request('GET', path + (suffix ? `?${suffix}` : ''));
      } catch (e) {
        if (e instanceof SDKError) e.attempts += total;
        throw e;
      }
      const [value, attempts, status] = result;
      total += attempts;
      if (!wire.all_pages) return [value, total, status];
      if (!value || !Array.isArray(value.items) || !(nextName in value)) throw new SDKError('PROTOCOL', false, total, status);
      items.push(...value.items);
      if (value[nextName] === null) return [{ items, [nextName]: null }, total, status];
      const token = String(value[nextName]);
      if (seen.has(token)) throw new SDKError('PROTOCOL', false, total, status);
      seen.add(token);
      query.set(cursorName, token);
    }
  }
}
