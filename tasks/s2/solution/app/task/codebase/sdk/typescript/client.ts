// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Cinder SDK. The load adapter shares a Client across concurrent operations.
declare const require: any;
const {randomUUID, randomBytes} = require('node:crypto');
const http = require('node:http'), https = require('node:https');
const {Buffer} = require('node:buffer');

export type Config = {base_url: string; billing_url?: string; api_key: string; max_retries?: number;
  timeout_ms?: number; backoff_base_ms?: number; backoff_max_ms?: number; jitter_seed?: number};
type Args = Record<string, any>;
const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
function classify(status: number): string {
  const codes: Record<number, string> = {401:'authentication',403:'permission',404:'not_found',408:'timeout',409:'conflict',
    413:'payload_too_large',429:'rate_limited',503:'overloaded'};
  return codes[status] || (status >= 500 ? 'internal' : 'invalid_request');
}
function failure(code: string, attempts: number, retryable = false) { return {result:'error', code, attempts, retryable}; }

// Preserve int64 spellings outside strings even on JS runtimes without JSON.parse source contexts.
export function exactJSON(source: string): any {
  // Most SSE frames contain only short numbers. Avoid tokenizing every
  // property name and string again when no int64 can need quoting.
  if (!/\d{16}/.test(source)) return JSON.parse(source);
  const exact = source.replace(/"(?:\\.|[^"\\])*"|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/g, (word) =>
    /^-?\d{16,}$/.test(word) ? JSON.stringify(word) : word);
  return JSON.parse(exact);
}
function wire(args: Args): string {
  const body: Args = {...args};
  for (const key of ['idempotency_key','request_id','include_usage','traffic_class']) delete body[key];
  if (args.include_usage) body.stream_options = {include_usage:true};
  return '{' + Object.entries(body).map(([k, v]) => {
    const value = k === 'seed' && typeof v === 'string' && /^-?(0|[1-9]\d*)$/.test(v) ? v : JSON.stringify(v);
    return JSON.stringify(k) + ':' + value;
  }).join(',') + '}';
}
function usage(row: any): any {
  return row == null ? null : Object.fromEntries(['prompt_tokens','completion_tokens','total_tokens'].map(k => [k, String(row[k])]));
}
function request(url: URL, method: string, headers: Args, payload: string | null, signal: AbortSignal): Promise<any> {
  const transport = url.protocol === 'https:' ? https : http;
  return new Promise((resolve, reject) => {
    const req = transport.request(url, {method, headers, signal}, resolve);
    req.on('error', reject);
    req.end(payload);
  });
}
async function readAll(response: any): Promise<string> {
  const chunks = [];
  for await (const chunk of response) chunks.push(chunk);
  return Buffer.concat(chunks).toString('utf8');
}

// One promise per HTTP stream. Using the socket's StringDecoder preserves
// partial UTF-8 characters without creating async iterator promises per token.
function readEvents(response: any, parse: (data: string, id: string | null) => any): Promise<any> {
  return new Promise((resolve, reject) => {
    let pending = '', settled = false;
    let fields: string[] = [], id: string | null = null;
    function stop(error: unknown, result?: any) {
      if (settled) return;
      settled = true;
      response.off('data', consume);
      if (error) reject(error);
      else resolve(result);
      response.destroy();
    }
    function consume(piece: string) {
      try {
        pending += piece;
        let end;
        while ((end = pending.indexOf('\n')) >= 0) {
          const line = pending.slice(0, end).replace(/\r$/, '');
          pending = pending.slice(end + 1);
          if (line.startsWith('id:')) id = line.slice(3).trim();
          if (line.startsWith('data:')) fields.push(line.slice(5).trimStart());
          // A disconnect before the empty line discards this entire event.
          if (line) continue;
          const data = fields.join('\n');
          const result = data ? parse(data, id) : undefined;
          fields = []; id = null;
          if (result !== undefined) { stop(null, result); return; }
        }
      } catch (error) { stop(error); }
    }
    function incomplete() {
      if (!settled) stop(new Error('incomplete stream'));
    }
    response.once('error', stop);
    response.once('end', incomplete);
    response.once('close', incomplete);
    response.setEncoding('utf8');
    response.on('data', consume);
  });
}

export class Client {
  private starts: number[] = [];
  private retries: number[] = [];
  private pendingRetries = 0;
  private rng: number;
  constructor(readonly config: Config) { this.rng = config.jitter_seed || randomBytes(4).readUInt32LE() || 1; }
  private credit(phase: 'start' | 'reserve' | 'finish', deadline = Infinity): boolean {
    const at = performance.now();
    while (this.starts.length && this.starts[0] <= at - 60000) this.starts.shift();
    while (this.retries.length && this.retries[0] <= at - 60000) this.retries.shift();
    if (phase === 'start') {
      this.starts.push(at);
      return true;
    }
    if (phase === 'finish') this.pendingRetries--;
    const reservedAhead = phase === 'reserve' ? this.pendingRetries : 0;
    const available = this.retries.length + reservedAhead < Math.floor(this.starts.length / 10);
    if (!available || at >= deadline) return false;
    if (phase === 'reserve') this.pendingRetries++;
    else this.retries.push(at);
    return true;
  }
  private waitMs(hint: number): number {
    let x = this.rng;
    x ^= x << 13; x ^= x >>> 17; x ^= x << 5;
    this.rng = x >>> 0;
    const cap = Math.min(this.config.backoff_max_ms ?? 8000, this.config.backoff_base_ms ?? 100);
    return Math.max(1000 * hint, this.rng / 2**32 * cap);
  }
  async chat(args: Args): Promise<any> {
    const timeout = this.config.timeout_ms ?? 10000, epoch = Date.now() + timeout, deadline = performance.now() + timeout;
    this.credit('start');
    const key = args.idempotency_key || randomUUID(), payload = wire(args);
    const url = new URL(this.config.base_url.replace(/\/$/, '') + '/v1/chat/completions');
    const headers: Args = {Authorization:'Bearer ' + this.config.api_key, 'Content-Type':'application/json',
      'Content-Length': Buffer.byteLength(payload), 'Idempotency-Key':key, 'X-IDD-Class':args.traffic_class || 'interactive',
      'X-IDD-Request-Id':args.request_id || randomUUID(), 'X-IDD-Deadline-Ms':String(epoch), 'X-IDD-Retry-Remaining':'0'};
    let attempts = 0, cursor = -1, finish: string | null = null, billed: any = null;
    const events: string[] = [];
    const controller = new AbortController(), timer = setTimeout(() => controller.abort(), timeout);
    try {
      while (performance.now() < deadline) {
        attempts++;
        let active = false;
        try {
          const response = await request(url, 'POST', headers, payload, controller.signal);
          if (response.statusCode !== 200) {
            await readAll(response);
            const status = response.statusCode, code = classify(status);
            if (headers['X-IDD-Stream-Id'] && [502,503].includes(status)) { await sleep(50); continue; }
            const retryable = [409,429,500,503].includes(status) && response.headers['x-idd-definite']?.toLowerCase() === 'true';
            if (!retryable || attempts !== 1 || (this.config.max_retries ?? 1) < 1 || !this.credit('reserve')) return failure(code, attempts, retryable);
            const hint = response.headers['retry-after'] || '';
            const wait = this.waitMs(/^\d+$/.test(hint) ? Number(hint) : 0);
            const remaining = deadline - performance.now();
            // Reserve at least as much time for execution as for overload cooldown.
            if (wait >= remaining || (status === 503 && wait * 2 >= remaining)) {
              this.credit('finish', 0);
              return failure(code, attempts, retryable);
            }
            await sleep(wait);
            if (!this.credit('finish', deadline)) return failure(code, attempts, retryable);
            continue;
          }
          if (!args.stream) {
            const obj = exactJSON(await readAll(response)), choice = obj.choices[0];
            return {result:'ok', attempts, value:{text:choice.message.content, finish_reason:choice.finish_reason,
              usage:usage(obj.usage), token_events:null, idempotency_key:key}};
          }
          active = true;
          const stream = response.headers['x-idd-stream-id'], release = response.headers['x-idd-release'];
          if (stream && release) {
            if (headers['X-IDD-Stream-Id'] && (stream !== headers['X-IDD-Stream-Id'] || release !== headers['X-IDD-Release'])) return failure('protocol', attempts);
            headers['X-IDD-Stream-Id'] = stream; headers['X-IDD-Release'] = release;
          }
          return await readEvents(response, (data, lineId) => {
            if (data === '[DONE]') {
              if (!finish) return failure('stream_error', attempts);
              return {result:'ok', attempts, value:{text:events.join(''), finish_reason:finish, usage:billed,
                token_events:events, idempotency_key:key}};
            }
            const event = exactJSON(data);
            if (event.error) return failure('stream_error', attempts);
            if (event.usage) billed = usage(event.usage);
            for (const choice of event.choices || []) {
              if (choice.delta && 'content' in choice.delta) {
                if (stream && lineId !== String(cursor + 1)) return failure('protocol', attempts);
                cursor++; events.push(choice.delta.content);
              }
              if (choice.finish_reason) finish = choice.finish_reason;
            }
          });
        } catch (error) {
          if (controller.signal.aborted) return failure('timeout', attempts);
          if (error instanceof SyntaxError || error instanceof TypeError) return failure('protocol', attempts);
          if (!headers['X-IDD-Stream-Id']) return failure(active ? 'stream_error' : 'connection', attempts);
          headers['Last-Event-ID'] = String(cursor);
          await sleep(50);
        }
      }
      return failure('timeout', attempts);
    } finally { clearTimeout(timer); }
  }
  async billing(args: Args): Promise<any> {
    const url = new URL((this.config.billing_url || this.config.base_url).replace(/\/$/, '') + '/v1/billing/usage');
    url.search = new URLSearchParams(args).toString();
    const signal = AbortSignal.timeout(this.config.timeout_ms ?? 10000);
    try {
      const response = await request(url, 'GET', {Authorization:'Bearer ' + this.config.api_key}, null, signal);
      const raw = await readAll(response);
      if (response.statusCode !== 200) return failure(classify(response.statusCode), 1);
      const rows = exactJSON(raw).data;
      for (const row of rows) for (const key of ['requests','prompt_tokens','completion_tokens','total_tokens']) row[key] = String(row[key]);
      return {result:'ok', attempts:1, value:rows};
    } catch (e) { return failure(signal.aborted ? 'timeout' : e instanceof SyntaxError ? 'protocol' : 'connection', 1); }
  }
}
