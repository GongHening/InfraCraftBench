// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/*
 * Lanternfish TypeScript SDK (lf-api-2).
 *
 *   const client = new Client({ baseUrls: ["http://10.88.0.11:8080"], apiKey: "lf-..." });
 *   const reply = await client.chat({ messages: [{ role: "user", content: "Hello" }], maxTokens: 16 });
 *
 * Requests retry only definite failures within a single call deadline.
 */

export const SDK_VERSION = "2.0.0";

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
  prompt_tokens?: string;
  completion_tokens?: string;
  total_tokens?: string;
  prompt_tokens_details?: { cached_tokens?: string; shared_cached_tokens?: string };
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
  tenant_id: string;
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

export function classify(status: number, serverCode?: string): string {
  if (status === 401 && serverCode === "key_revoked") return serverCode;
  if (status === 503 && serverCode === "auth_unavailable") return serverCode;
  const codes: Record<number, string> = {
    400: "invalid_request",
    401: "authentication",
    403: "permission",
    404: "not_found",
    409: "conflict",
    429: "rate_limited",
    503: "overloaded",
  };
  return codes[status] ?? "internal";
}

/** FNV-1a 32 of a text. No request carries it, because it would tell what the prompt is. */
export function fingerprint(text: string): string {
  let h = 0x811c9dc5;
  for (const b of new TextEncoder().encode(text)) {
    h ^= b;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h.toString(16);
}

function newRequestId(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return "lf-" + Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

// Quote integer *tokens* before parsing. Strings and floating point tokens are left opaque.
// A numeric object key must remain invalid JSON.
function parseExact(text: string): any {
  const tokens = /"(?:\\[\s\S]|[^"\\])*"|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/g;
  return JSON.parse(text.replace(tokens, (token, at) => {
    if (token[0] === '"' || /[.eE]/.test(token)) return token;
    let end = at + token.length;
    while (end < text.length && /\s/.test(text[end])) end++;
    return text[end] === ":" ? token : '"' + token + '"';
  }));
}

function responseJSON(text: string, attempts: number): any {
  try {
    return parseExact(text);
  } catch {
    throw new LanternfishError("protocol", "malformed JSON", 200, false, attempts);
  }
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function readEvents(response: Response, attempts: number): Promise<unknown[]> {
  const events: unknown[] = [];
  if (!response.body) return events;
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  for (;;) {
    const chunk = await reader.read();
    if (chunk.done) break;
    buffer += decoder.decode(chunk.value, { stream: true });
    let index = buffer.search(/\r?\n\r?\n/);
    while (index >= 0) {
      const block = buffer.slice(0, index);
      buffer = buffer.slice(index + (buffer[index] === "\r" ? 4 : 2));
      index = buffer.search(/\r?\n\r?\n/);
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
      events.push(responseJSON(data, attempts));
    }
  }
  throw new LanternfishError("protocol", "stream ended without [DONE]", 200, false, attempts);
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

  constructor(private readonly config: ClientConfig) {
    if (!config.baseUrls || config.baseUrls.length === 0) throw new Error("at least one base URL is required");
    this.baseUrls = config.baseUrls.map((url) => url.replace(/\/+$/, ""));
    this.timeoutMs = config.timeoutMs ?? 30000;
    this.maxRetries = config.maxRetries ?? 1;
    this.backoffBaseMs = config.backoffBaseMs ?? 200;
  }

  private async request(
    method: string,
    path: string,
    body?: string,
    stream = false,
    requestId?: string,
  ): Promise<Reply> {
    const deadline = performance.now() + this.timeoutMs;
    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.config.apiKey}`,
      Accept: "application/json",
      "X-LF-Request-Id": requestId ?? newRequestId(),
      "X-LF-SDK": `typescript/${SDK_VERSION}`,
    };
    if (body !== undefined) headers["Content-Type"] = "application/json";
    let index = 0;
    for (let attempt = 1; ; attempt++) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), Math.max(1, deadline - performance.now()));
      try {
        const response = await fetch(this.baseUrls[index] + path, { method, body, headers, signal: controller.signal, redirect: "manual" });
        if (response.status < 400) {
          const events = stream && response.status === 200 ? await readEvents(response, attempt) : null;
          const text = events === null ? await response.text() : "";
          return { status: response.status, headers: response.headers, text, events, attempts: attempt };
        }
        const text = await response.text();
        let serverError;
        try { serverError = parseExact(text)?.error; } catch { /* use the HTTP status */ }
        const retryable = (response.status === 429 || response.status === 503)
          && response.headers.get("x-lf-definite")?.toLowerCase() === "true";
        const retryAfter = response.headers.get("retry-after") ?? "";
        const wait = Math.max(this.backoffBaseMs, /^[0-9]+$/.test(retryAfter) ? 1000 * Number(retryAfter) : 0);
        if (!retryable || attempt > 1 || this.maxRetries <= 0 || performance.now() + wait >= deadline) {
          throw new LanternfishError(classify(response.status, serverError?.code), serverError?.message ?? text,
                                    response.status, retryable, attempt);
        }
        await sleep(wait);
        if (response.status === 503) index = (index + 1) % this.baseUrls.length;
      } catch (error) {
        if (error instanceof LanternfishError) throw error;
        const timedOut = controller.signal.aborted || performance.now() >= deadline;
        const cause = (error as { cause?: { code?: string } }).cause;
        const refused = !timedOut && cause?.code === "ECONNREFUSED";
        if (!refused || attempt > 1 || this.maxRetries <= 0) {
          throw new LanternfishError(timedOut ? "timeout" : "connection", String(error), 0, refused, attempt);
        }
        index = (index + 1) % this.baseUrls.length;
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
      stream: args.stream ?? false,
    };
    if (args.stream) payload.stream_options = { include_usage: args.includeUsage ?? true };
    if (args.promptRef) payload.lf_prompt_ref = args.promptRef;
    const seed = args.seed ?? "0";
    if (!/^-?(0|[1-9][0-9]*)$/.test(seed) || BigInt.asIntN(64, BigInt(seed)) !== BigInt(seed)) {
      throw new LanternfishError("invalid_request", "seed is outside int64", 0, false, 0);
    }
    const body = JSON.stringify(payload).slice(0, -1) + ',"seed":' + seed + '}';
    const reply = await this.request("POST", "/v1/chat/completions", body, args.stream ?? false, args.requestId);
    const requestId = reply.headers.get("x-lf-request-id") ?? "";
    if (!args.stream) {
      const body = responseJSON(reply.text, reply.attempts);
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
    return { ...responseJSON(reply.text, reply.attempts), attempts: reply.attempts };
  }

  async usage(from: number, to: number, tenantId?: string): Promise<Record<string, unknown>> {
    const query = new URLSearchParams({ from: String(from), to: String(to) });
    if (tenantId !== undefined) query.set("tenant_id", tenantId);
    const reply = await this.request("GET", "/v1/usage?" + query.toString(), undefined, false);
    return { ...responseJSON(reply.text, reply.attempts), attempts: reply.attempts };
  }

  async sharedHits(from: string, to: string, tenantId?: string): Promise<{ attempts: number; data: unknown[] }> {
    const query = new URLSearchParams({ from_ms: from, to_ms: to });
    if (tenantId !== undefined) query.set("tenant_id", tenantId);
    const reply = await this.request("GET", "/v1/audit/shared-hits?" + query.toString());
    return { data: responseJSON(reply.text, reply.attempts).data, attempts: reply.attempts };
  }
}
