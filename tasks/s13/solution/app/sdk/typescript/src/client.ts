// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Halyard TypeScript client. Node >= 22 (global fetch); no runtime dependencies.
import { countPromptTokens, Message } from "./template";
import { defaultTokenizer } from "./tokenizer";

export type Config = {
  base_url: string;
  billing_url?: string;
  api_key: string;
  timeout_ms?: number;
  max_retries?: number;
  backoff_ms?: number;
  session?: string | null;
};

export type ChatArgs = {
  model: string;
  messages: Message[];
  max_tokens?: number;
  temperature?: number;
  top_p?: number;
  seed?: string;
  stop?: string | string[];
  stream?: boolean;
  include_usage?: boolean;
  idempotency_key?: string;
  request_id?: string;
  session?: string;
  on_event?: (content: string) => boolean | void;
};

type Int64 = number | string;
export type Usage = { prompt_tokens: Int64; completion_tokens: Int64; total_tokens: Int64 };

export type ChatResult = {
  text: string;
  finish_reason: string;
  usage: Usage | null;
  token_events: string[] | null;
  served: { release: string | null; adapter: string | null; template: string | null };
  response_id: string | null;
  idempotency_key: string;
  request_id: string | null;
  attempts: number;
};

const CODES: Record<number, string> = {
  400: "invalid_request", 401: "authentication", 403: "permission", 404: "not_found", 409: "conflict",
  429: "overloaded", 500: "internal", 502: "upstream", 503: "overloaded",
};

export class HalyardError extends Error {
  constructor(readonly code: string, readonly status: number | null, readonly retryable: boolean, public attempts: number, message: string, readonly retryAfterMs = 0) {
    super(code + ": " + message);
  }
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

declare const require: any;

function uuid4(): string {
  return require("node:crypto").randomUUID();
}

// Preserve integer literals outside the exactly representable range before JSON.parse rounds
// them. Consume complete string literals first, so numbers in text or quoted keys stay intact.
function parseWireJSON(text: string): any {
  const tokens = /"(?:\\[\s\S]|[^"\\])*"|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/g;
  return JSON.parse(text.replace(tokens, (token) => {
    if (token[0] === '"' || /[.eE]/.test(token) || Number.isSafeInteger(Number(token))) return token;
    return JSON.stringify(token);
  }));
}

// The seed travels as a decimal string inside the SDK and as a JSON integer on the wire.
function wireBody(args: ChatArgs): string {
  const body: Record<string, unknown> = { model: args.model, messages: args.messages, stream: !!args.stream };
  if (args.max_tokens !== undefined) body.max_tokens = args.max_tokens;
  if (args.temperature !== undefined) body.temperature = args.temperature;
  if (args.top_p !== undefined) body.top_p = args.top_p;
  if (args.stop !== undefined) body.stop = args.stop;
  if (args.stream) body.stream_options = { include_usage: !!args.include_usage };
  let text = JSON.stringify(body);
  if (args.seed !== undefined) {
    if (!/^-?[0-9]{1,19}$/.test(String(args.seed))) throw new HalyardError("invalid_request", null, false, 0, "seed must be an int64 decimal string");
    const seed = BigInt(args.seed);
    if (BigInt.asIntN(64, seed) !== seed) throw new HalyardError("invalid_request", null, false, 0, "seed outside int64");
    text = text.slice(0, -1) + ',"seed":' + seed.toString() + "}";
  }
  return text;
}

export class Client {
  constructor(readonly config: Config) {}

  private get timeout(): number {
    return this.config.timeout_ms ?? 10000;
  }

  async chat(args: ChatArgs): Promise<ChatResult> {
    const key = args.idempotency_key || uuid4();
    const requestId = args.request_id || uuid4();
    const body = wireBody(args);
    const maxRetries = this.config.max_retries ?? 1;
    for (let attempts = 1; ; attempts++) {
      const headers: Record<string, string> = {
        Authorization: "Bearer " + this.config.api_key,
        "Content-Type": "application/json",
        "Idempotency-Key": key,
        "X-Halyard-Retry": attempts > 1 ? "1" : "0",
      };
      headers["X-IDD-Request-Id"] = requestId;
      const session = args.session || this.config.session;
      if (session) headers["X-Halyard-Session"] = session;
      try {
        return await this.attempt(args, body, headers, key, attempts);
      } catch (error) {
        if (error instanceof HalyardError && error.retryable && attempts <= maxRetries) {
          await sleep(Math.max(this.config.backoff_ms ?? 200, error.retryAfterMs));
          continue;
        }
        if (error instanceof HalyardError) error.attempts = attempts;
        throw error;
      }
    }
  }

  private async attempt(args: ChatArgs, body: string, headers: Record<string, string>, key: string, attempts: number): Promise<ChatResult> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeout);
    try {
      let response: Response;
      try {
        response = await fetch(this.config.base_url + "/v1/chat/completions", { method: "POST", headers, body, signal: controller.signal });
      } catch (error) {
        throw new HalyardError(controller.signal.aborted ? "timeout" : "connection", null, false, attempts, String(error));
      }
      if (response.status !== 200) {
        const text = await response.text();
        let errorCode = CODES[response.status] ?? "internal";
        try {
          if (response.status === 409 && JSON.parse(text)?.error?.code === "release_unavailable") errorCode = "release_unavailable";
        } catch { /* A missing error body does not change the status mapping. */ }
        const retryable = response.headers.get("X-Halyard-Definite") === "true" &&
          (response.status === 429 || response.status === 503 || errorCode === "release_unavailable");
        const after = response.headers.get("Retry-After") || "";
        throw new HalyardError(errorCode, response.status, retryable, attempts, text.slice(0, 200),
          /^[0-9]+$/.test(after) ? Number(after) * 1000 : 0);
      }
      const adapter = response.headers.get("X-Halyard-Adapter");
      const served = { release: response.headers.get("X-Halyard-Release"), adapter: adapter === "-" ? null : adapter,
                       template: response.headers.get("X-Halyard-Template") };
      const requestId = response.headers.get("X-IDD-Request-Id");
      if (!args.stream) {
        const obj = parseWireJSON(await response.text());
        const choice = obj.choices[0];
        return { text: choice.message.content, finish_reason: choice.finish_reason, usage: obj.usage ?? null, token_events: null,
                 served, response_id: obj.id ?? null, idempotency_key: key, request_id: requestId, attempts };
      }
      return await this.readStream(args, response, served, key, requestId, attempts, controller);
    } finally {
      clearTimeout(timer);
    }
  }

  private async readStream(args: ChatArgs, response: Response, served: ChatResult["served"], key: string, requestId: string | null,
                           attempts: number, controller: AbortController): Promise<ChatResult> {
    if (!response.body) throw new HalyardError("protocol", 200, false, attempts, "no response body");
    const reader = response.body.getReader();
    const decoder = new TextDecoder("utf-8");
    const events: string[] = [];
    let pending = "";
    let finish: string | null = null;
    let usage: Usage | null = null;
    let responseId: string | null = null;
    let done = false;
    while (!done) {
      let chunk: ReadableStreamReadResult<Uint8Array>;
      try {
        chunk = await reader.read();
      } catch (error) {
        throw new HalyardError(controller.signal.aborted ? "timeout" : "stream_error", 200, false, attempts, String(error));
      }
      if (chunk.done) break;
      pending += decoder.decode(chunk.value, { stream: true });
      let boundary: number;
      while ((boundary = pending.indexOf("\n\n")) >= 0) {
        const block = pending.slice(0, boundary);
        pending = pending.slice(boundary + 2);
        const data = block.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5).trimStart()).join("\n");
        if (!data) continue;
        if (data === "[DONE]") {
          done = true;
          break;
        }
        const obj = parseWireJSON(data);
        if (obj.error) throw new HalyardError("stream_error", 200, false, attempts, JSON.stringify(obj.error));
        responseId = obj.id ?? responseId;
        if (obj.usage) usage = obj.usage;
        for (const choice of obj.choices ?? []) {
          if (choice.delta && typeof choice.delta.content === "string") {
            events.push(choice.delta.content);
            if (args.on_event && args.on_event(choice.delta.content) === false) {
              controller.abort();
              throw new HalyardError("cancelled", 200, false, attempts, "closed by caller");
            }
          }
          if (choice.finish_reason) finish = choice.finish_reason;
        }
      }
    }
    if (!done || finish === null) throw new HalyardError("stream_error", 200, false, attempts, "incomplete stream");
    return { text: events.join(""), finish_reason: finish, usage, token_events: events, served, response_id: responseId,
             idempotency_key: key, request_id: requestId, attempts };
  }

  countPromptTokens(messages: Message[], release: string): { prompt_tokens: number; template: string; release: string } {
    return { ...countPromptTokens(defaultTokenizer(), messages, release), release };
  }

  private async getJSON(path: string): Promise<any> {
    const base = this.config.billing_url || this.config.base_url;
    let response: Response;
    try {
      response = await fetch(base + path, { headers: { Authorization: "Bearer " + this.config.api_key } });
    } catch (error) {
      throw new HalyardError("connection", null, false, 1, String(error));
    }
    const text = await response.text();
    if (response.status !== 200) throw new HalyardError(CODES[response.status] ?? "internal", response.status, false, 1, text.slice(0, 200));
    return parseWireJSON(text);
  }

  async billingUsage(args: { tenant: string; from: number; to: number; group_by?: string }): Promise<any[]> {
    const query = new URLSearchParams({ tenant: args.tenant, from: String(args.from), to: String(args.to), group_by: args.group_by ?? "release" });
    return (await this.getJSON("/v1/billing/usage?" + query.toString())).data;
  }

  async billingRecords(args: { tenant: string; from: number; to: number; limit?: number; cursor?: string | null }): Promise<any> {
    const params: Record<string, string> = { tenant: args.tenant, from: String(args.from), to: String(args.to), limit: String(args.limit ?? 100) };
    if (args.cursor) params.cursor = args.cursor;
    return this.getJSON("/v1/billing/records?" + new URLSearchParams(params).toString());
  }
}
