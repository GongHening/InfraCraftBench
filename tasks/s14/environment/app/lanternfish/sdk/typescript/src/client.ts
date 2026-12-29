// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/*
 * Lanternfish TypeScript SDK (lf-api-1).
 *
 *   const client = new Client({ baseUrls: ["http://10.88.0.11:8080"], apiKey: "lf-..." });
 *   const reply = await client.chat({ messages: [{ role: "user", content: "Hello" }], maxTokens: 16 });
 *
 * Requests rotate over the configured gateway replicas and are retried with exponential backoff
 * when a replica is busy, unreachable or has not yet loaded a key.
 */

export const SDK_VERSION = "0.9.1";

export interface ClientConfig {
  baseUrls: string[];
  apiKey: string;
  timeoutMs?: number;
  maxRetries?: number;
  backoffBaseMs?: number;
  backoffMaxMs?: number;
}

export interface ChatMessage {
  role: string;
  content: string;
}

export interface ChatArgs {
  messages: ChatMessage[];
  model?: string;
  maxTokens?: number;
  temperature?: number;
  topP?: number;
  /** Signed 64-bit seed as a decimal string. */
  seed?: string;
  stream?: boolean;
  includeUsage?: boolean;
  promptRef?: string;
  requestId?: string;
}

export interface Usage {
  prompt_tokens?: number;
  completion_tokens?: number;
  total_tokens?: number;
  prompt_tokens_details?: { cached_tokens?: number; shared_cached_tokens?: number };
}

export interface ChatResult {
  text: string;
  finishReason: string | null;
  usage: Usage;
  tokenEvents: string[] | null;
  requestId: string;
  attempts: number;
}

export interface Whoami {
  tenant_id: number;
  name: string;
  shared_opt_in: boolean;
  key_id: string;
  attempts: number;
}

export class LanternfishError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly status: number,
    readonly retryable: boolean,
    readonly attempts: number,
  ) {
    super(message);
  }
}

/** Statuses that a later attempt, possibly on another replica, may turn into a success. */
const RETRYABLE = new Set([401, 403, 408, 409, 429, 500, 502, 503, 504]);

export function classify(status: number): string {
  const codes: Record<number, string> = {
    400: "invalid_request",
    401: "authentication",
    403: "permission",
    404: "not_found",
    409: "conflict",
    429: "rate_limited",
    503: "overloaded",
  };
  return codes[status] ?? (status >= 500 ? "internal" : "invalid_request");
}

/** FNV-1a 32 of the leading message; keeps a conversation on one replica. */
export function fingerprint(text: string): string {
  let h = 0x811c9dc5;
  for (const b of new TextEncoder().encode(text)) {
    h ^= b;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h.toString(16);
}

function newRequestId(): string {
  const bytes = new Uint8Array(16);
  for (let i = 0; i < bytes.length; i++) bytes[i] = Math.floor(Math.random() * 256);
  return "lf-" + Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function errorMessage(text: string): string {
  try {
    const body = JSON.parse(text);
    return String(body.error?.message ?? text);
  } catch {
    return text.slice(0, 200);
  }
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function readEvents(response: Response): Promise<unknown[]> {
  const events: unknown[] = [];
  if (!response.body) return events;
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  for (;;) {
    const chunk = await reader.read();
    if (chunk.done) break;
    buffer += decoder.decode(chunk.value, { stream: true });
    let index = buffer.indexOf("\n\n");
    while (index >= 0) {
      const block = buffer.slice(0, index);
      buffer = buffer.slice(index + 2);
      index = buffer.indexOf("\n\n");
      const data = block
        .split("\n")
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5).trimStart())
        .join("\n");
      if (!data) continue;
      if (data === "[DONE]") {
        events.push(null);
        return events;
      }
      events.push(JSON.parse(data));
    }
  }
  throw new LanternfishError("protocol", "stream ended without [DONE]", 200, false, 0);
}

interface Reply {
  status: number;
  headers: Headers;
  text: string;
  events: unknown[] | null;
  attempts: number;
}

export class Client {
  private readonly baseUrls: string[];
  private readonly timeoutMs: number;
  private readonly maxRetries: number;
  private readonly backoffBaseMs: number;
  private readonly backoffMaxMs: number;

  constructor(private readonly config: ClientConfig) {
    if (!config.baseUrls || config.baseUrls.length === 0) throw new Error("at least one base URL is required");
    this.baseUrls = config.baseUrls.map((url) => url.replace(/\/+$/, ""));
    this.timeoutMs = config.timeoutMs ?? 30000;
    this.maxRetries = config.maxRetries ?? 2;
    this.backoffBaseMs = config.backoffBaseMs ?? 200;
    this.backoffMaxMs = config.backoffMaxMs ?? 2000;
  }

  private backoff(attempt: number, retryAfter: string | null, deadline: number): number {
    let wait = Math.min(this.backoffMaxMs, this.backoffBaseMs * 2 ** (attempt - 1)) * Math.random();
    if (retryAfter && /^[0-9]+$/.test(retryAfter)) wait = Math.max(wait, 1000 * Number(retryAfter));
    return Math.max(0, Math.min(wait, deadline - Date.now()));
  }

  private async request(
    method: string,
    path: string,
    payload: unknown,
    stream: boolean,
    requestId?: string,
    affinity?: string,
  ): Promise<Reply> {
    const deadline = Date.now() + this.timeoutMs;
    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.config.apiKey}`,
      Accept: "application/json",
      "X-LF-Request-Id": requestId ?? newRequestId(),
      "X-LF-SDK": `typescript/${SDK_VERSION}`,
    };
    const body = payload === undefined ? undefined : JSON.stringify(payload);
    if (body !== undefined) headers["Content-Type"] = "application/json";
    if (affinity) headers["X-LF-Affinity"] = affinity;
    let attempt = 0;
    for (;;) {
      attempt += 1;
      const base = this.baseUrls[(attempt - 1) % this.baseUrls.length];
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), Math.max(1, deadline - Date.now()));
      try {
        const response = await fetch(base + path, { method, body, headers, signal: controller.signal });
        if (response.status < 400) {
          if (stream && response.status === 200) {
            const events = await readEvents(response);
            return { status: response.status, headers: response.headers, text: "", events, attempts: attempt };
          }
          const text = await response.text();
          return { status: response.status, headers: response.headers, text, events: null, attempts: attempt };
        }
        const text = await response.text();
        if (RETRYABLE.has(response.status) && attempt <= this.maxRetries && Date.now() < deadline) {
          await sleep(this.backoff(attempt, response.headers.get("retry-after"), deadline));
          continue;
        }
        throw new LanternfishError(classify(response.status), errorMessage(text), response.status, RETRYABLE.has(response.status), attempt);
      } catch (error) {
        if (error instanceof LanternfishError) throw error;
        const timedOut = Date.now() >= deadline;
        if (!timedOut && attempt <= this.maxRetries) {
          await sleep(this.backoff(attempt, null, deadline));
          continue;
        }
        throw new LanternfishError(timedOut ? "timeout" : "connection", String(error), 0, !timedOut, attempt);
      } finally {
        clearTimeout(timer);
      }
    }
  }

  async chat(args: ChatArgs): Promise<ChatResult> {
    const payload: Record<string, unknown> = {
      model: args.model ?? "sim-7b-v1",
      messages: args.messages,
      max_tokens: args.maxTokens ?? 64,
      temperature: args.temperature ?? 1,
      top_p: args.topP ?? 1,
      seed: Number(args.seed ?? "0"),
      stream: args.stream ?? false,
    };
    if (args.stream) payload.stream_options = { include_usage: args.includeUsage ?? true };
    if (args.promptRef) payload.lf_prompt_ref = args.promptRef;
    const affinity = args.messages.length > 0 ? fingerprint(args.messages[0].content) : undefined;
    const reply = await this.request("POST", "/v1/chat/completions", payload, args.stream ?? false, args.requestId, affinity);
    const requestId = reply.headers.get("x-lf-request-id") ?? "";
    if (!args.stream) {
      const body = JSON.parse(reply.text);
      const choice = body.choices[0];
      return {
        text: choice.message.content,
        finishReason: choice.finish_reason,
        usage: body.usage ?? {},
        tokenEvents: null,
        requestId,
        attempts: reply.attempts,
      };
    }
    let text = "";
    let finishReason: string | null = null;
    let usage: Usage = {};
    const tokenEvents: string[] = [];
    for (const event of reply.events ?? []) {
      if (event === null) break;
      const e = event as any;
      if (e.error) throw new LanternfishError("internal", String(e.error.message ?? "stream error"), 200, false, reply.attempts);
      if (e.usage) usage = e.usage;
      for (const choice of e.choices ?? []) {
        if (choice.delta && typeof choice.delta.content === "string") {
          tokenEvents.push(choice.delta.content);
          text += choice.delta.content;
        }
        if (choice.finish_reason) finishReason = choice.finish_reason;
      }
    }
    return { text, finishReason, usage, tokenEvents, requestId, attempts: reply.attempts };
  }

  async whoami(): Promise<Whoami> {
    const reply = await this.request("GET", "/v1/whoami", undefined, false);
    return { ...JSON.parse(reply.text), attempts: reply.attempts };
  }

  async usage(from: number, to: number, tenantId?: string): Promise<Record<string, unknown>> {
    const query = new URLSearchParams({ from: String(from), to: String(to) });
    if (tenantId !== undefined) query.set("tenant_id", tenantId);
    const reply = await this.request("GET", "/v1/usage?" + query.toString(), undefined, false);
    return { ...JSON.parse(reply.text), attempts: reply.attempts };
  }
}
