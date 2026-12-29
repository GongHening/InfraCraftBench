// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import { readSync, writeSync } from 'node:fs';

const MAX_FRAME = 16 * 1024 * 1024;
const SDK_VERSION = '1.0.0';

type Frame = { [key: string]: unknown };

function readExact(size: number): Uint8Array {
  const buffer = new Uint8Array(size);
  let offset = 0;
  while (offset < size) {
    const read = readSync(0, buffer, offset, size - offset, null);
    if (read === 0) {
      throw new Error('stdin closed');
    }
    offset += read;
  }
  return buffer;
}

function writeAll(data: Uint8Array): void {
  let offset = 0;
  while (offset < data.length) {
    offset += writeSync(1, data.subarray(offset));
  }
}

function readFrame(): Frame {
  const head = readExact(4);
  const size = new DataView(head.buffer, head.byteOffset, 4).getUint32(0, false);
  if (size > MAX_FRAME) {
    throw new Error('frame too large');
  }
  const text = new TextDecoder('utf-8', { fatal: true }).decode(readExact(size));
  return JSON.parse(text) as Frame;
}

function writeFrame(value: Frame): void {
  const body = new TextEncoder().encode(JSON.stringify(value));
  const head = new Uint8Array(4);
  new DataView(head.buffer).setUint32(0, body.length, false);
  writeAll(head);
  writeAll(body);
}

const FEATURES = ['ingest', 'delete', 'get', 'retrieve', 'answer', 'usage', 'session', 'citation_text', 'compare_versions'];
const encode = new TextEncoder();
const decode = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

function failure(kind: string, attempts: number, code = '', retryable = false): Frame {
  return { result: 'error', kind, code, retryable, attempts };
}

async function parseEvents(response: Response): Promise<Frame> {
  const tokens: string[] = [];
  let meta: Frame | undefined;
  let done: Frame | undefined;
  let lines: string[] = [];
  let event = '';
  for (const raw of decode.decode(await response.arrayBuffer()).split('\n')) {
    const line = raw.replace(/\r$/, '');
    if (line.startsWith('event:')) {
      event = line.slice(6).trim();
    } else if (line.startsWith('data:')) {
      lines.push(line.slice(5).replace(/^ /, ''));
    } else if (line === '' && lines.length) {
      const data = JSON.parse(lines.join('\n')) as Frame;
      if (event === 'meta' && !meta) {
        meta = data;
      } else if (event === 'token' && meta && !done && data.index === tokens.length && typeof data.text === 'string') {
        tokens.push(data.text);
      } else if (event === 'done' && meta && !done) {
        done = data;
      } else {
        throw new Error('unexpected SSE event');
      }
      event = '';
      lines = [];
    }
  }
  if (!meta || !done) throw new Error('incomplete SSE stream');
  return { ...(meta.view === undefined ? {} : { view: meta.view }),
           answer: tokens.join(''), token_events: tokens, citations: meta.citations,
           template_version: meta.template_version, finish_reason: done.finish_reason, usage: done.usage };
}

class Client {
  private session: string | null = null;
  private jitter: number;
  constructor(private config: Frame) {
    this.jitter = Number(config.jitter_seed ?? (crypto.getRandomValues(new Uint32Array(1))[0] || 1));
  }

  private wait(attempt: number, after: number): number {
    this.jitter ^= this.jitter << 13;
    this.jitter ^= this.jitter >>> 17;
    this.jitter ^= this.jitter << 5;
    const ceiling = Math.min(Number(this.config.backoff_max_ms ?? 2000),
                             Number(this.config.backoff_base_ms ?? 100) * 2 ** (attempt - 1));
    return Math.max(after, Math.floor((this.jitter >>> 0) * ceiling / 2 ** 32));
  }

  async operate(op: string, args: Frame): Promise<Frame> {
    const success = (value: Frame, attempts = 0): Frame => ({ result: 'ok', value, attempts });
    if (op === 'session_set') this.session = args.token as string | null;
    if (op === 'session_clear') this.session = null;
    if (['session_get', 'session_set', 'session_clear'].includes(op)) return success({ token: this.session });
    if (op === 'compare_versions') {
      const a = BigInt(String(args.a)), b = BigInt(String(args.b));
      return success({ order: a > b ? 1 : a < b ? -1 : 0 });
    }
    if (op === 'citation_text') {
      const bytes = encode.encode(String(args.text));
      const start = Number(args.start), end = Number(args.end);
      if (!(Number.isInteger(start) && Number.isInteger(end) && start >= 0 && start <= end && end <= bytes.length)) {
        return failure('invalid_offsets', 0);
      }
      try {
        decode.decode(bytes.subarray(0, start));
        return success({ text: decode.decode(bytes.subarray(start, end)) });
      } catch {
        return failure('invalid_offsets', 0);
      }
    }

    const deadline = Date.now() + Number(this.config.timeout_ms ?? 10000);
    const headers: Record<string, string> = {
      Authorization: 'Bearer ' + String(this.config.api_key),
      'X-Quarry-Request-Id': String(args.request_id ?? crypto.randomUUID()),
      'X-Quarry-Deadline-Ms': String(deadline)
    };
    if (this.config.session !== false && this.session !== null) headers['X-Quarry-Session'] = this.session;
    if (['ingest', 'delete', 'retrieve', 'answer'].includes(op)) {
      headers['Idempotency-Key'] = String(args.idempotency_key ?? crypto.randomUUID());
    }
    const document = '/v1/collections/' + encodeURIComponent(String(args.collection)) + '/documents/' +
                     encodeURIComponent(String(args.doc_id));
    let method = 'GET', path = document, body: Frame | undefined;
    switch (op) {
      case 'ingest':
        method = 'PUT';
        body = { text: args.text, labels: args.labels };
        break;
      case 'get': break;
      case 'delete': method = 'DELETE'; break;
      case 'usage': path = '/v1/usage?from=' + String(args.from) + '&to=' + String(args.to); break;
      case 'answer':
      case 'retrieve':
        method = 'POST';
        path = '/v1/' + op;
        body = { ...args };
        delete body.idempotency_key;
        delete body.request_id;
        if (op === 'answer') body.stream = args.stream === true;
        break;
      default: return failure('protocol', 0);
    }
    const data = body === undefined ? undefined : JSON.stringify(body);
    if (data !== undefined) headers['Content-Type'] = 'application/json';
    const maxRetries = Number(this.config.max_retries ?? 2);
    const streaming = op === 'answer' && args.stream === true;
    const base = String(this.config.base_url).replace(/\/+$/, '');
    for (let attempt = 1; ; attempt++) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) return failure('timeout', attempt - 1);
      const signal = AbortSignal.timeout(remaining);
      let response: Response | undefined;
      try {
        response = await fetch(base + path, { method, headers, body: data, signal, redirect: 'manual' });
        if (response.ok) {
          const token = response.headers.get('X-Quarry-Session');
          if (this.config.session !== false && token !== null) this.session = token;
          if (streaming) return success(await parseEvents(response), attempt);
          const value = await response.json() as Frame;
          if (op === 'answer') value.token_events = null;
          return success(value, attempt);
        }
      } catch {
        if (response?.ok && streaming) return failure('stream_error', attempt);
        if (signal.aborted) return failure('timeout', attempt);
        if (response) return failure('protocol', attempt);
      }

      let retry = true, after = 0;
      let error = failure('connection', attempt);
      if (response) {
        const { status } = response;
        let envelope: Frame | undefined;
        try {
          envelope = (await response.json())?.error;
        } catch {
          if (signal.aborted) return failure('timeout', attempt);
        }
        const code = String(envelope?.code ?? '');
        const definiteRetry = envelope?.definite === true && envelope.retryable === true;
        retry = definiteRetry || !envelope && (status === 502 || status === 503);
        const kinds: Record<number, string> = {
          400: code === 'INVALID_SESSION' ? 'invalid_session' : 'invalid_request',
          401: 'authentication', 403: 'permission', 404: 'not_found',
          409: code === 'QUOTA_EXCEEDED' ? 'quota_exceeded' : 'conflict',
          413: 'payload_too_large', 429: 'rate_limited', 500: 'internal',
          502: 'unavailable', 503: 'unavailable', 504: 'timeout'
        };
        error = failure(envelope || retry ? kinds[status] ?? 'protocol' : 'protocol', attempt, code, definiteRetry);
        after = Math.max(0, Number(response.headers.get('Retry-After-Ms')) || 0);
      }
      if (!retry || attempt > maxRetries) return error;
      const delay = this.wait(attempt, after);
      if (Date.now() + delay >= deadline) return error;
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
}

async function main(): Promise<void> {
  let client: Client | undefined;
  for (;;) {
    let frame: Frame;
    try {
      frame = readFrame();
    } catch {
      return;
    }
    switch (frame.cmd) {
      case 'hello':
        writeFrame({ lang: 'typescript', sdk_version: SDK_VERSION, features: FEATURES });
        break;
      case 'connect':
        client = new Client(frame.config as Frame);
        writeFrame({ result: 'ok' });
        break;
      case 'op': {
        let reply: Frame;
        try {
          reply = client ? await client.operate(String(frame.op), (frame.args ?? {}) as Frame) : failure('protocol', 0);
        } catch {
          reply = failure('protocol', 0);
        }
        writeFrame({ id: frame.id, ...reply });
        break;
      }
      case 'close':
        client = undefined;
        writeFrame({ result: 'ok' });
        break;
      case 'bye':
        writeFrame({ result: 'ok' });
        return;
      default:
        writeFrame(failure('protocol', 0));
    }
  }
}

void main();
