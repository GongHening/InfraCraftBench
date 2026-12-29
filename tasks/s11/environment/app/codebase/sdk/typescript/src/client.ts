// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Fennel chat completion client (Node 22, global fetch).

import { APIError, ConnectionError, FennelError, FennelTimeout, StreamError } from "./errors";
import { DONE, Payload, SSEParser } from "./sse";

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

export type Usage = { prompt_tokens: number; completion_tokens: number; total_tokens: number };

export type Completion = {
  requestId: string;
  content: string;
  finishReason: string;
  usage: Usage | null;
  attempts: number;
};

const RETRY_STATUSES = new Set([429, 500, 502, 503, 504]);
const BACKOFF_MS = 200;

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function newRequestId(): string {
  return "fnl-" + crypto.randomUUID().replace(/-/g, "");
}

function toWire(body: ChatBody): string {
  const wire: Record<string, unknown> = { ...body };
  if (body.seed !== undefined) {
    wire.seed = Number(body.seed);
  }
  return JSON.stringify(wire);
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
    this.timeoutMs = options.timeoutMs ?? 5000;
    this.idleTimeoutMs = options.idleTimeoutMs ?? this.timeoutMs;
    this.maxRetries = options.maxRetries ?? 2;
    this.chat = {
      create: (body, requestId) => this.create(body, requestId),
      stream: (body, requestId) => new ChatStream(this, body, requestId),
    };
  }

  async send(body: ChatBody, requestId?: string): Promise<Opened> {
    let attempts = 0;
    for (;;) {
      attempts += 1;
      const rid = requestId ?? newRequestId();
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), this.timeoutMs);
      try {
        const response = await fetch(this.baseUrl + "/v1/chat/completions", {
          method: "POST",
          headers: {
            Authorization: "Bearer " + this.apiKey,
            "Content-Type": "application/json",
            "X-Fennel-Request-Id": rid,
          },
          body: toWire(body),
          signal: controller.signal,
        });
        clearTimeout(timer);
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
        if (RETRY_STATUSES.has(response.status) && attempts <= this.maxRetries) {
          await delay(BACKOFF_MS);
          continue;
        }
        const retryAfter = response.headers.get("Retry-After");
        throw new APIError(
          response.status,
          code,
          message,
          (response.headers.get("X-Fennel-Definite") ?? "").toLowerCase() === "true",
          retryAfter && /^[0-9]+$/.test(retryAfter) ? Number(retryAfter) * 1000 : null,
          attempts,
        );
      } catch (error) {
        clearTimeout(timer);
        if (error instanceof FennelError) {
          throw error;
        }
        if (attempts <= this.maxRetries) {
          await delay(BACKOFF_MS);
          continue;
        }
        if (controller.signal.aborted) {
          throw new FennelTimeout("request timed out", attempts);
        }
        throw new ConnectionError(String(error), attempts);
      }
    }
  }

  async create(body: ChatBody, requestId?: string): Promise<Completion> {
    const opened = await this.send({ ...body, stream: false }, requestId);
    const doc = JSON.parse(await opened.response.text());
    const choice = doc.choices[0];
    return {
      requestId: opened.requestId,
      content: choice.message.content,
      finishReason: choice.finish_reason,
      usage: doc.usage ?? null,
      attempts: opened.attempts,
    };
  }
}

export class ChatStream implements AsyncIterable<string> {
  events: string[] = [];
  finishReason: string | null = null;
  usage: Usage | null = null;
  attempts = 0;
  requestId: string | null;
  private cancelled = false;

  constructor(private readonly client: FennelClient, private readonly body: ChatBody, requestId?: string) {
    this.requestId = requestId ?? null;
  }

  cancel(): void {
    this.cancelled = true;
  }

  async *[Symbol.asyncIterator](): AsyncIterator<string> {
    let retries = this.client.maxRetries;
    let skip = 0;
    for (;;) {
      const opened = await this.client.send({ ...this.body, stream: true }, this.requestId ?? undefined);
      this.attempts += opened.attempts;
      this.requestId = opened.requestId;
      const stream = opened.response.body;
      if (stream === null) {
        throw new StreamError("empty response body", this.attempts, this.events);
      }
      const reader = stream.getReader();
      const parser = new SSEParser();
      try {
        for (;;) {
          const next = await readWithTimeout(reader, this.client.idleTimeoutMs);
          if (next === "timeout") {
            throw new FennelTimeout("stream idle", this.attempts, this.events);
          }
          if (next.done) {
            return;
          }
          const text = new TextDecoder().decode(next.value);
          for (const payload of parser.push(text)) {
            if (this.cancelled || payload === DONE) {
              return;
            }
            const event = payload as Payload;
            if (event.error) {
              throw new StreamError(String(event.error.code), this.attempts, this.events);
            }
            if (event.usage) {
              this.usage = event.usage as Usage;
            }
            for (const choice of (event.choices ?? []) as Payload[]) {
              const delta = (choice.delta ?? {}) as Payload;
              if ("content" in delta) {
                if (skip > 0) {
                  skip -= 1;
                } else {
                  this.events.push(String(delta.content));
                  yield String(delta.content);
                }
              }
              if (choice.finish_reason) {
                this.finishReason = String(choice.finish_reason);
              }
            }
          }
        }
      } catch (error) {
        if (error instanceof StreamError) {
          throw error;
        }
        if (retries > 0) {
          retries -= 1;
          skip = this.events.length;
          await delay(BACKOFF_MS);
          continue;
        }
        if (error instanceof FennelError) {
          throw error;
        }
        throw new StreamError(String(error), this.attempts, this.events);
      }
    }
  }
}
