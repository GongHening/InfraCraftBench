// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Twinlake client with stable identity, failover and a monotonic deadline per logical operation.
import {randomUUID} from 'node:crypto';
import {AttemptRecord, fromResponse, localError, TwinlakeError} from './errors';
import {request, Outcome} from './transport';
import {RouteCache} from './routes';
import {sha256Hex} from './wire';

export interface Config {
  seeds: string[];
  api_key: string;
  timeout_ms: number;
  max_retries: number;
  backoff_base_ms: number;
  backoff_max_ms: number;
  jitter_seed: number;
}

export function configFrom(value: Record<string, unknown>): Config {
  const seeds = value['seeds'];
  const apiKey = value['api_key'];
  if (!Array.isArray(seeds) || seeds.length === 0 || !seeds.every((s) => typeof s === 'string') ||
      typeof apiKey !== 'string') {
    throw new Error('configure needs seeds and api_key');
  }
  const integer = (name: string, fallback: number): number => {
    const v = value[name];
    if (v === undefined) {
      return fallback;
    }
    if (typeof v !== 'number' || !Number.isInteger(v) || v < 0) {
      throw new Error(name + ' must be a nonnegative integer');
    }
    return v;
  };
  const config: Config = {
    seeds: seeds as string[], api_key: apiKey, timeout_ms: integer('timeout_ms', 10000),
    max_retries: integer('max_retries', 3), backoff_base_ms: integer('backoff_base_ms', 100),
    backoff_max_ms: integer('backoff_max_ms', 2000), jitter_seed: integer('jitter_seed', 0),
  };
  if (config.max_retries > 10) {
    throw new Error('max_retries above 10');
  }
  return config;
}

export interface Call {
  method: string;
  path: string;
  body: Uint8Array | null;
  headers: Record<string, string>;
  deadline: number;
}

// xorshift64* generator seeded from jitter_seed: deterministic jitter and weighted choice.
export class Rng {
  private state: bigint;

  constructor(seed: number) {
    this.state = (BigInt(seed) ^ 0x9E3779B97F4A7C15n) & 0xFFFFFFFFFFFFFFFFn;
    if (this.state === 0n) {
      this.state = 1n;
    }
  }

  next(): number {
    let x = this.state;
    x ^= x >> 12n;
    x ^= (x << 25n) & 0xFFFFFFFFFFFFFFFFn;
    x ^= x >> 27n;
    this.state = x;
    const out = (x * 0x2545F4914F6CDD1Dn) & 0xFFFFFFFFFFFFFFFFn;
    return Number(out >> 11n) / 9007199254740992;
  }
}

export class Client {
  readonly config: Config;
  readonly routes: RouteCache;
  readonly rng: Rng;

  constructor(config: Config) {
    this.config = config;
    this.rng = new Rng(config.jitter_seed);
    this.routes = new RouteCache(config.seeds, config.api_key, () => this.rng.next());
  }

  private call(method: string, path: string, body: Uint8Array | null, extra: Record<string, string | undefined>): Call {
    const headers: Record<string, string> = {Authorization: 'Bearer ' + this.config.api_key, Accept: 'application/json'};
    for (const [name, value] of Object.entries(extra)) {
      if (value !== undefined) {
        headers[name] = value;
      }
    }
    return {method, path, body, headers, deadline: performance.now() + this.config.timeout_ms};
  }

  async putObject(namespace: string, key: string, data: Uint8Array, idempotencyKey?: string,
                  traceparent?: string): Promise<Record<string, unknown>> {
    const call = this.call('PUT', '/api/v1/objects/' + namespace + '/' + key, data, {
      'X-Content-SHA256': sha256Hex(data), 'Content-Type': 'application/octet-stream',
      'Idempotency-Key': idempotencyKey === undefined ? randomUUID() : idempotencyKey, traceparent,
    });
    return this.mutation(call);
  }

  async getObject(namespace: string, key: string): Promise<Record<string, unknown>> {
    return this.read(this.call('GET', '/api/v1/objects/' + namespace + '/' + key, null, {}), null);
  }

  async chat(model: string, messages: unknown[], maxTokens: number, seed: string, temperature?: number,
             requestId?: string, idempotencyKey?: string, traceparent?: string): Promise<Record<string, unknown>> {
    // The seed is an int64 decimal string; it is spliced into the JSON text to avoid IEEE754 rounding.
    if (!/^-?(0|[1-9][0-9]{0,18})$/.test(seed)) {
      throw new Error('seed must be a decimal int64 string');
    }
    const parts = ['"model":' + JSON.stringify(model), '"messages":' + JSON.stringify(messages),
                   '"max_tokens":' + String(maxTokens), '"seed":' + seed];
    if (temperature !== undefined) {
      parts.push('"temperature":' + JSON.stringify(temperature));
    }
    const body = new TextEncoder().encode('{' + parts.join(',') + '}');
    const call = this.call('POST', '/v1/chat/completions', body, {
      'Content-Type': 'application/json', 'X-Content-SHA256': sha256Hex(body),
      'X-IDD-Request-Id': requestId === undefined ? randomUUID().replace(/-/g, '').slice(0, 24) : requestId,
      'Idempotency-Key': idempotencyKey === undefined ? randomUUID() : idempotencyKey, traceparent,
    });
    return this.read(call, model);
  }

  async usage(): Promise<Record<string, unknown>> {
    return this.read(this.call('GET', '/api/v1/usage', null, {}), null);
  }

  async balance(): Promise<Record<string, unknown>> {
    return this.read(this.call('GET', '/api/v1/billing/balance', null, {}), null);
  }

  async routeView(): Promise<Record<string, unknown>> {
    const document = await this.routes.current(performance.now() + this.config.timeout_ms);
    return {epoch: document.epoch.toString(), primary: document.primary, ttl_ms: document.ttlMs,
            issued_by: document.issuedBy};
  }

  backoffMs(retry: number): number {
    const base = Math.min(this.config.backoff_max_ms, this.config.backoff_base_ms * Math.pow(2, retry - 1));
    return base * (0.5 + 0.5 * this.rng.next());
  }

  private value(call: Call, result: Outcome, region: string): Record<string, unknown> {
    const headers = result.headers;
    if (call.method === 'GET' && call.path.startsWith('/api/v1/objects/')) {
      let binary = '';
      for (let i = 0; i < result.body.length; i += 16384) {
        binary += String.fromCharCode(...result.body.subarray(i, i + 16384));
      }
      return {data_b64: btoa(binary), version_id: headers['x-object-version'],
              sha256: headers['etag'].replace(/^"|"$/g, ''), region};
    }
    const value = JSON.parse(new TextDecoder('utf-8', {fatal: true}).decode(result.body));
    if (call.method === 'PUT') {
      return {version_id: value.version_id, bytes: value.bytes, sha256: value.sha256, epoch: value.epoch,
              region: headers['x-geo-region'] || region};
    }
    if (call.path === '/v1/chat/completions') {
      const choice = value.choices[0];
      return {text: choice.message.content, finish_reason: choice.finish_reason, usage: value.usage,
              served_region: headers['x-idd-served-region'], served_version: headers['x-idd-served-model-version'],
              request_id: call.headers['X-IDD-Request-Id'], idempotency_key: call.headers['Idempotency-Key']};
    }
    const fields = call.path.endsWith('/usage') ? ['requests', 'prompt_tokens', 'completion_tokens', 'cost_nanos']
                                                 : ['initial_nanos', 'cost_nanos', 'balance_nanos'];
    return Object.fromEntries(fields.map(k => [k, value[k]]));
  }

  private async attempt(call: Call, [region, url]: [string, string], attempts: AttemptRecord[]): Promise<{
    value?: Record<string, unknown>; error?: TwinlakeError; retryAfter: number
  }> {
    const remaining = call.deadline - performance.now();
    if (remaining <= 0) return {error: localError('DEADLINE_EXCEEDED', region, 'deadline passed'), retryAfter: 0};
    const result = await request(call.method, url.replace(/\/+$/, '') + call.path, call.headers, call.body, remaining);
    attempts.push({region, transport: result.transport, status: result.status});
    if (result.transport !== null) {
      this.routes.invalidate();
      const code = {refused: 'CONNECTION_REFUSED', lost: 'CONNECTION_LOST', partial: 'CONNECTION_LOST',
                    timeout: 'DEADLINE_EXCEEDED'}[result.transport];
      return {error: localError(code, region, result.transport), retryAfter: 0};
    }
    if (result.status !== null && result.status >= 200 && result.status < 300) {
      try {
        return {value: {...this.value(call, result, region), _attempts: attempts}, retryAfter: 0};
      } catch {
        return {error: new TwinlakeError({code:'UNEXPECTED_RESPONSE', definite:false, retryable:false,
          region, http_status:result.status, epoch:result.headers['x-geo-epoch'] ?? null}, 'invalid reply'), retryAfter: 0};
      }
    }
    const hint = result.headers['retry-after-ms'];
    const error = fromResponse(result.status!, result.headers, result.body, region);
    if (['REGION_NOT_PRIMARY', 'REGION_FENCED', 'NOT_SERVING', 'VERSION_NOT_IN_REGION'].includes(error.info.code)) {
      this.routes.invalidate();
    }
    return {error, retryAfter: hint && /^\d+$/.test(hint) ? Number(hint) : 0};
  }

  private async wait(call: Call, retry: number, hint: number): Promise<boolean> {
    const delay = Math.max(this.backoffMs(retry), hint);
    if (performance.now() + delay >= call.deadline) return false;
    await new Promise(resolve => setTimeout(resolve, delay));
    return true;
  }

  private async mutation(call: Call): Promise<Record<string, unknown>> {
    const attempts: AttemptRecord[] = [];
    let redirectedFrom: string | null = null;
    let last: TwinlakeError;
    for (let n = 0; n <= this.config.max_retries; n += 1) {
      const dest = await this.routes.primaryUrl(call.deadline);
      if (dest[0] === redirectedFrom) break;
      const reply = await this.attempt(call, dest, attempts);
      if (reply.value) return reply.value;
      last = reply.error!;
      last.attempts = attempts;
      if (n === this.config.max_retries || redirectedFrom !== null) break;
      const code = last.info.code;
      if (code === 'REGION_NOT_PRIMARY' || code === 'REGION_FENCED') {
        redirectedFrom = dest[0];
      } else if (code === 'CONNECTION_REFUSED') {
        continue;
      } else if (['SWITCHOVER_IN_PROGRESS', 'OVERLOADED', 'UNAVAILABLE', 'TIMEOUT', 'CONNECTION_LOST'].includes(code)) {
        if (!await this.wait(call, n + 1, reply.retryAfter)) break;
      } else {
        break;
      }
    }
    throw last!;
  }

  private async read(call: Call, model: string | null): Promise<Record<string, unknown>> {
    const attempts: AttemptRecord[] = [];
    let dest = await this.routes.pickServing(model, new Set(), call.deadline);
    let switched = false;
    let replaying = false;
    let last: TwinlakeError;
    for (let n = 0; n <= this.config.max_retries; n += 1) {
      const reply = await this.attempt(call, dest, attempts);
      if (reply.value) return reply.value;
      last = reply.error!;
      last.attempts = attempts;
      if (n === this.config.max_retries) break;
      const code = last.info.code;
      const transport = attempts[attempts.length - 1]?.transport;
      if (transport === 'partial') {
        replaying = true;
        await this.routes.current(call.deadline);
      } else if (code === 'NOT_SERVING' || code === 'VERSION_NOT_IN_REGION' || transport === 'refused' || transport === 'lost') {
        if (replaying) {
          await this.routes.current(call.deadline);
          continue;
        }
        if (switched) break;
        try {
          dest = await this.routes.pickServing(model, new Set([dest[0]]), call.deadline);
        } catch (problem) {
          if (problem instanceof TwinlakeError) break;
          throw problem;
        }
        switched = true;
      } else if (['UNAVAILABLE', 'TIMEOUT', 'OVERLOADED'].includes(code)) {
        if (!await this.wait(call, n + 1, reply.retryAfter)) break;
      } else {
        break;
      }
    }
    throw last!;
  }
}
