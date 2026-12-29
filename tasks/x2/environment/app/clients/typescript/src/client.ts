// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Thin raw HTTP client for the Quarry public API (task/interfaces/api.md), Node.js 22+.
//
// One HTTP request per call: no retries, no session handling, no idempotency keys. 64-bit values
// stay the decimal strings of the wire format (JSON.parse is safe because the API never sends a
// 64-bit quantity as a JSON number). The SDK of task/interfaces/sdk.md is built on top of this.

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

export interface RawResponse {
  status: number;
  headers: Record<string, string>;
  body: Uint8Array;
}

export interface SseEvent {
  event: string;
  data: Json;
}

export class TransportError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'TransportError';
  }
}

const encoder = new TextEncoder();

export function encodeBody(value: Json): Uint8Array {
  return encoder.encode(canonical(value));
}

// Sorted keys, no spaces. Non-ASCII characters are escaped like Python's ensure_ascii.
export function canonical(value: Json): string {
  if (value === null || typeof value === 'boolean' || typeof value === 'number') {
    return JSON.stringify(value);
  }
  if (typeof value === 'string') {
    return asciiString(value);
  }
  if (Array.isArray(value)) {
    return '[' + value.map((item) => canonical(item)).join(',') + ']';
  }
  const keys = Object.keys(value).sort();
  return '{' + keys.map((key) => asciiString(key) + ':' + canonical(value[key])).join(',') + '}';
}

function asciiString(text: string): string {
  const json = JSON.stringify(text);
  let out = '';
  for (let i = 0; i < json.length; i++) {
    const unit = json.charCodeAt(i);
    out += unit < 0x80 ? json[i] : '\\u' + unit.toString(16).padStart(4, '0');
  }
  return out;
}

export function parseJson(body: Uint8Array): Json {
  if (body.length === 0) {
    return null;
  }
  return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(body)) as Json;
}

export function errorOf(response: RawResponse): { [key: string]: Json } | null {
  if (response.status >= 200 && response.status < 300) {
    return null;
  }
  try {
    const value = parseJson(response.body);
    if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
      const error = value['error'];
      if (error !== null && typeof error === 'object' && !Array.isArray(error)) {
        return error;
      }
    }
  } catch {
    return null;
  }
  return null;
}

function headerRecord(headers: Headers): Record<string, string> {
  const out: Record<string, string> = {};
  headers.forEach((value, name) => {
    out[name.toLowerCase()] = value;
  });
  return out;
}

export class RawClient {
  readonly baseUrl: string;
  readonly token: string | null;
  readonly timeoutMs: number;

  constructor(baseUrl: string, token: string | null, timeoutMs = 10000) {
    if (!baseUrl.startsWith('http://')) {
      throw new Error('baseUrl must be http://host:port');
    }
    this.baseUrl = baseUrl.replace(/\/+$/, '');
    this.token = token;
    this.timeoutMs = timeoutMs;
  }

  private headers(extra: Record<string, string> | undefined, hasBody: boolean): Record<string, string> {
    const headers: Record<string, string> = { 'User-Agent': 'quarry-raw-typescript/0.1', Accept: 'application/json' };
    if (this.token !== null) {
      headers['Authorization'] = 'Bearer ' + this.token;
    }
    if (hasBody) {
      headers['Content-Type'] = 'application/json';
    }
    if (extra !== undefined) {
      for (const name of Object.keys(extra)) {
        headers[name] = extra[name];
      }
    }
    return headers;
  }

  private async send(method: string, path: string, body: Json | undefined,
                     extra: Record<string, string> | undefined): Promise<Response> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      return await fetch(this.baseUrl + path, {
        method,
        headers: this.headers(extra, body !== undefined),
        body: body === undefined ? undefined : canonical(body),
        signal: controller.signal,
      });
    } catch (error) {
      throw new TransportError(String(error));
    } finally {
      clearTimeout(timer);
    }
  }

  async request(method: string, path: string, body?: Json, extra?: Record<string, string>): Promise<RawResponse> {
    const response = await this.send(method, path, body, extra);
    const bytes = new Uint8Array(await response.arrayBuffer());
    return { status: response.status, headers: headerRecord(response.headers), body: bytes };
  }

  // Yields the response head first (as an event named "http" whose data is the status), then the
  // events of a text/event-stream body. Lines may end in LF or CR LF.
  async *stream(method: string, path: string, body?: Json, extra?: Record<string, string>): AsyncGenerator<SseEvent | RawResponse> {
    const response = await this.send(method, path, body, extra);
    const head = headerRecord(response.headers);
    const type = head['content-type'] ?? '';
    const source = response.body;
    if (response.status !== 200 || !type.startsWith('text/event-stream') || source === null) {
      yield { status: response.status, headers: head, body: new Uint8Array(await response.arrayBuffer()) };
      return;
    }
    yield { status: response.status, headers: head, body: new Uint8Array(0) };
    const reader = source.getReader();
    const decoder = new TextDecoder('utf-8', { fatal: true });
    let buffer = '';
    let event = 'message';
    let data: string[] = [];
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) {
        break;
      }
      buffer += decoder.decode(chunk.value, { stream: true });
      let newline = buffer.indexOf('\n');
      while (newline >= 0) {
        let line = buffer.slice(0, newline);
        buffer = buffer.slice(newline + 1);
        if (line.endsWith('\r')) {
          line = line.slice(0, -1);
        }
        if (line === '') {
          if (data.length > 0) {
            yield { event, data: JSON.parse(data.join('\n')) as Json };
          }
          event = 'message';
          data = [];
        } else if (line.startsWith('event:')) {
          event = line.slice(6).trim();
        } else if (line.startsWith('data:')) {
          data.push(line.slice(5).replace(/^ /, ''));
        }
        newline = buffer.indexOf('\n');
      }
    }
  }

  static documentPath(collection: string, docId: string): string {
    return '/v1/collections/' + encodeURIComponent(collection) + '/documents/' + encodeURIComponent(docId);
  }

  putDocument(collection: string, docId: string, text: string, labels?: Record<string, string>,
              extra?: Record<string, string>): Promise<RawResponse> {
    const body: { [key: string]: Json } = { text };
    if (labels !== undefined && Object.keys(labels).length > 0) {
      body['labels'] = labels;
    }
    return this.request('PUT', RawClient.documentPath(collection, docId), body, extra);
  }

  deleteDocument(collection: string, docId: string, extra?: Record<string, string>): Promise<RawResponse> {
    return this.request('DELETE', RawClient.documentPath(collection, docId), undefined, extra);
  }

  getDocument(collection: string, docId: string, extra?: Record<string, string>): Promise<RawResponse> {
    return this.request('GET', RawClient.documentPath(collection, docId), undefined, extra);
  }

  getChunk(collection: string, chunkId: string, includeVector = false, extra?: Record<string, string>): Promise<RawResponse> {
    const path = '/v1/collections/' + encodeURIComponent(collection) + '/chunks/' + encodeURIComponent(chunkId) +
      (includeVector ? '?include=vector' : '');
    return this.request('GET', path, undefined, extra);
  }

  retrieve(query: string, k?: number, filter?: Json, extra?: Record<string, string>): Promise<RawResponse> {
    const body: { [key: string]: Json } = { query };
    if (k !== undefined) {
      body['k'] = k;
    }
    if (filter !== undefined) {
      body['filter'] = filter;
    }
    return this.request('POST', '/v1/retrieve', body, extra);
  }

  answer(body: { [key: string]: Json }, extra?: Record<string, string>): Promise<RawResponse> {
    return this.request('POST', '/v1/answer', { ...body, stream: false }, extra);
  }

  answerStream(body: { [key: string]: Json }, extra?: Record<string, string>): AsyncGenerator<SseEvent | RawResponse> {
    return this.stream('POST', '/v1/answer', { ...body, stream: true }, extra);
  }

  usage(fromS: number, toS: number, extra?: Record<string, string>): Promise<RawResponse> {
    return this.request('GET', '/v1/usage?from=' + String(fromS) + '&to=' + String(toS), undefined, extra);
  }
}
