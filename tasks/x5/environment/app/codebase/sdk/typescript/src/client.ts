// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Twinlake client: request construction is provided; the retry, redirect and failover algorithm is not.
import {randomUUID} from 'node:crypto';
import {NotImplementedError} from './errors';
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
    this.routes = new RouteCache(config.seeds, config.api_key);
    this.rng = new Rng(config.jitter_seed);
  }

  private call(method: string, path: string, body: Uint8Array | null, extra: Record<string, string | undefined>): Call {
    const headers: Record<string, string> = {Authorization: 'Bearer ' + this.config.api_key, Accept: 'application/json'};
    for (const [name, value] of Object.entries(extra)) {
      if (value !== undefined) {
        headers[name] = value;
      }
    }
    return {method, path, body, headers, deadline: Date.now() + this.config.timeout_ms};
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
      'Content-Type': 'application/json',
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
    const document = await this.routes.current(Date.now() + this.config.timeout_ms);
    return {epoch: document.epoch.toString(), primary: document.primary, ttl_ms: document.ttlMs,
            issued_by: document.issuedBy};
  }

  backoffMs(retry: number): number {
    const base = Math.min(this.config.backoff_max_ms, this.config.backoff_base_ms * Math.pow(2, retry - 1));
    return base * (0.5 + 0.5 * this.rng.next());
  }

  private async mutation(call: Call): Promise<Record<string, unknown>> {
    throw new NotImplementedError('mutation retry and redirect algorithm (sdk.md section 4) is not implemented');
  }

  private async read(call: Call, model: string | null): Promise<Record<string, unknown>> {
    throw new NotImplementedError('read/inference failover algorithm (sdk.md section 4) is not implemented');
  }
}
