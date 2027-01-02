// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Fennel chat completion client (Node 22, global fetch).

import { APIError, ConnectionError, FennelError, FennelTimeout, StreamError } from "./errors";
import { DONE, SSEParser, parsePayload } from "./sse";

export type ClientOptions = {
  baseUrl: string;
  apiKey: string;
  timeoutMs?: number;
  idleTimeoutMs?: number;
  maxRetries?: number;
};

export type Message = { role: string; content: string };

export type ChatBody = {
  model: string;
  messages: Message[];
  max_tokens?: number;
  temperature?: number;
  top_p?: number;
  seed?: number | bigint | string;
  stop?: string | string[];
  stream?: boolean;
  stream_options?: { include_usage?: boolean };
  [member: string]: unknown;
};

export type Usage = { prompt_tokens: string; completion_tokens: string; total_tokens: string };

export type Completion = {
  requestId: string;
  content: string;
  finishReason: string;
  usage: Usage | null;
  attempts: number;
};

const RETRY_STATUSES = new Set([409, 503]);
const BACKOFF_MS = 250;

function delay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    signal.throwIfAborted();
    const cancel = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", cancel);
      resolve();
    }, ms);
    signal.addEventListener("abort", cancel, { once: true });
  });
}

export function newRequestId(): string {
  return "fnl-" + crypto.randomUUID().replace(/-/g, "");
}

function toWire(body: ChatBody): string {
  // JSON.stringify cannot write a bigint, and a number would round the seed.
  const {seed, ...rest} = body;
  if (seed === undefined) return JSON.stringify(rest);
  if (typeof seed === "number" && !Number.isSafeInteger(seed)) throw new RangeError("unsafe numeric seed");
  const value = BigInt(seed);
  if (BigInt.asIntN(64, value) !== value) throw new RangeError("seed outside int64");
  const fields = JSON.stringify(rest).slice(1, -1);
  return '{' + fields + (fields ? ',' : '') + '"seed":' + value.toString() + '}';
}

type Opened = { response: Response; requestId: string; attempts: number; controller: AbortController };

type ReadResult = ReadableStreamReadResult<Uint8Array> | "timeout";

function readWithTimeout(reader: ReadableStreamDefaultReader<Uint8Array>, ms: number): Promise<ReadResult> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => resolve("timeout"), ms);
    reader.read().then(
      (result) => {
        clearTimeout(timer);
        resolve(result);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

export class FennelClient {
  readonly baseUrl: string;
  readonly apiKey: string;
  readonly timeoutMs: number;
  readonly idleTimeoutMs: number;
  readonly maxRetries: number;
  readonly chat: {
    create: (body: ChatBody, requestId?: string) => Promise<Completion>;
    stream: (body: ChatBody, requestId?: string) => ChatStream;
  };

  constructor(options: ClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.apiKey = options.apiKey;
    this.timeoutMs = options.timeoutMs ?? 60000;
    this.idleTimeoutMs = options.idleTimeoutMs ?? this.timeoutMs;
    this.maxRetries = options.maxRetries ?? 1;
    this.chat = {
      create: (body, requestId) => this.create(body, requestId),
      stream: (body, requestId) => new ChatStream(this, body, requestId),
    };
  }

  async send(body: ChatBody, requestId?: string, controller = new AbortController()): Promise<Opened> {
    let attempts = 0;
    const rid = requestId ?? newRequestId();
    const payload = toWire(body);
    for (;;) {
      attempts += 1;
      controller.signal.throwIfAborted();
      const timer = setTimeout(() => controller.abort(), this.timeoutMs);
      try {
        const response = await fetch(this.baseUrl + "/v1/chat/completions", {
          method: "POST",
          headers: {
            Authorization: "Bearer " + this.apiKey,
            "Content-Type": "application/json",
            "X-Fennel-Request-Id": rid,
          },
          body: payload,
          redirect: "error",
          signal: controller.signal,
        });
        if (response.ok) {
          return { response, requestId: rid, attempts, controller };
        }
        const text = await response.text();
        let code: string | null = null;
        let message = text.slice(0, 200);
        try {
          const parsed = JSON.parse(text);
          code = parsed?.error?.code ?? null;
          message = parsed?.error?.message ?? message;
        } catch {
          // not JSON
        }
        const definite = response.headers.get("X-Fennel-Definite")?.toLowerCase() === "true";
        const after = response.headers.get("Retry-After") ?? "";
        const retryAfterMs = /^\d+$/.test(after) ? Number(after) * 1000 : null;
        if (definite && RETRY_STATUSES.has(response.status) && attempts <= this.maxRetries) {
          clearTimeout(timer);
          await delay(Math.max(BACKOFF_MS, retryAfterMs ?? 0), controller.signal);
          continue;
        }
        throw new APIError(response.status, code, message, definite, retryAfterMs, attempts);
      } catch (error) {
        if (error instanceof FennelError) {
          throw error;
        }
        if (controller.signal.aborted) {
          throw new FennelTimeout("request timed out", attempts);
        }
        throw new ConnectionError(String(error), attempts);
      } finally {
        clearTimeout(timer);
      }
    }
  }

  async create(body: ChatBody, requestId?: string): Promise<Completion> {
    const opened = await this.send({ ...body, stream: false }, requestId);
    const timer = setTimeout(() => opened.controller.abort(), this.timeoutMs);
    try {
      const doc = parsePayload(await opened.response.text());
      const choice = doc.choices[0];
      return {
        requestId: opened.requestId,
        content: choice.message.content,
        finishReason: choice.finish_reason,
        usage: doc.usage ?? null,
        attempts: opened.attempts,
      };
    } catch (error) {
      if (opened.controller.signal.aborted) {
        throw new FennelTimeout("response timed out", opened.attempts);
      }
      throw new StreamError(String(error), opened.attempts);
    } finally {
      clearTimeout(timer);
    }
  }
}

export class ChatStream implements AsyncIterable<string> {
  events: string[] = [];
  finishReason: string | null = null;
  usage: Usage | null = null;
  attempts = 0;
  requestId: string | null;
  private cancelled = false;
  private readonly controller = new AbortController();

  constructor(private readonly client: FennelClient, private readonly body: ChatBody, requestId?: string) {
    this.requestId = requestId ?? null;
  }

  cancel(): void {
    this.cancelled = true;
    this.controller.abort();
  }

  async *[Symbol.asyncIterator](): AsyncIterator<string> {
    if (this.cancelled) return;
    let opened: Opened;
    try {
      opened = await this.client.send({ ...this.body, stream: true }, this.requestId ?? undefined, this.controller);
    } catch (error) {
      if (this.cancelled) return;
      throw error;
    }
    if (this.cancelled) return;
    this.attempts = opened.attempts;
    this.requestId = opened.requestId;
    const reader = opened.response.body?.getReader();
    if (!reader) throw new StreamError("empty response body", this.attempts, this.events);
    const parser = new SSEParser();
    const decoder = new TextDecoder("utf-8", {fatal: true});
    try {
      while (!this.cancelled) {
        const next = await readWithTimeout(reader, this.client.idleTimeoutMs);
        if (next === "timeout") throw new FennelTimeout("stream idle", this.attempts, this.events);
        if (next.done) throw new StreamError("stream closed before [DONE]", this.attempts, this.events);
        for (const event of parser.push(decoder.decode(next.value, {stream: true}))) {
          if (event === DONE || this.cancelled) return;
          if (event.error) throw new StreamError(String(event.error.code), this.attempts, this.events);
          if (event.usage) this.usage = event.usage;
          for (const choice of event.choices ?? []) {
            if (choice.delta && "content" in choice.delta) {
              this.events.push(choice.delta.content);
              yield choice.delta.content;
            }
            if (choice.finish_reason) this.finishReason = choice.finish_reason;
          }
        }
      }
    } catch (error) {
      if (this.cancelled) return;
      if (error instanceof FennelError) throw error;
      throw new StreamError(String(error), this.attempts, this.events);
    } finally {
      this.controller.abort();
      reader.releaseLock();
    }
  }
}
