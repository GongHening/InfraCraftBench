// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* SDK testee: framed JSON commands on stdin, framed results on stdout (interfaces/sdk.md §6). */
declare const process: any;
declare const Buffer: any;

import { ChatResult, Client, LanternfishError, SDK_VERSION } from "./client";

let client: Client | undefined;
let input = Buffer.alloc(0);

function frame(value: unknown): void {
  const bytes = Buffer.from(JSON.stringify(value), "utf8");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(bytes.length, 0);
  process.stdout.write(Buffer.concat([header, bytes]));
}

function decimal(value: unknown): string | null {
  return value === undefined || value === null ? null : String(value);
}

function chatValue(result: ChatResult): Record<string, unknown> {
  const usage = result.usage ?? {};
  const details = usage.prompt_tokens_details ?? {};
  return {
    text: result.text,
    finish_reason: result.finishReason,
    usage: {
      prompt_tokens: decimal(usage.prompt_tokens ?? 0),
      completion_tokens: decimal(usage.completion_tokens ?? 0),
      total_tokens: decimal(usage.total_tokens ?? 0),
      cached_tokens: decimal(details.cached_tokens ?? 0),
      shared_cached_tokens: decimal(details.shared_cached_tokens ?? 0),
    },
    token_events: result.tokenEvents,
    request_id: result.requestId,
  };
}

async function operation(name: string, args: any): Promise<{ attempts: number; value: unknown }> {
  if (!client) throw new LanternfishError("invalid_request", "connect first", 0, false, 0);
  if (name === "chat") {
    const result = await client.chat({
      messages: args.messages,
      model: args.model,
      maxTokens: args.max_tokens,
      temperature: args.temperature,
      topP: args.top_p,
      seed: args.seed,
      stream: args.stream,
      includeUsage: args.include_usage,
      promptRef: args.prompt_ref,
      requestId: args.request_id,
    });
    return { attempts: result.attempts, value: chatValue(result) };
  }
  if (name === "whoami") {
    const body = await client.whoami();
    return {
      attempts: body.attempts,
      value: { tenant_id: decimal(body.tenant_id), name: body.name, shared_opt_in: Boolean(body.shared_opt_in), key_id: body.key_id },
    };
  }
  if (name === "usage") {
    const body: any = await client.usage(Number(args.from), Number(args.to), args.tenant_id);
    const value: Record<string, unknown> = { tenant_id: decimal(body.tenant_id), from: decimal(body.from), to: decimal(body.to) };
    for (const field of ["requests", "prompt_tokens", "cached_tokens", "shared_cached_tokens", "completion_tokens", "charge_nano"]) {
      value[field] = decimal(body[field] ?? 0);
    }
    return { attempts: body.attempts, value };
  }
  if (name === "shared_hits") {
    const result = await client.sharedHits(args.from_ms, args.to_ms, args.tenant_id);
    return { attempts: result.attempts, value: result.data };
  }
  throw new LanternfishError("invalid_request", `unsupported operation ${name}`, 0, false, 0);
}

async function handle(command: any): Promise<boolean> {
  switch (command.cmd) {
    case "hello":
      frame({ lang: "typescript", sdk_version: SDK_VERSION, features: ["chat", "whoami", "usage", "shared_hits"] });
      return true;
    case "connect": {
      const c = command.config;
      client = new Client({
        baseUrls: c.base_urls,
        apiKey: c.api_key,
        timeoutMs: c.timeout_ms,
        maxRetries: c.max_retries,
        backoffBaseMs: c.backoff_base_ms,
        backoffMaxMs: c.backoff_max_ms,
      });
      frame({ result: "ok" });
      return true;
    }
    case "close":
      client = undefined;
      frame({ result: "ok" });
      return true;
    case "bye":
      return false;
    case "op":
      try {
        const { attempts, value } = await operation(command.op, command.args ?? {});
        frame({ id: command.id, result: "ok", attempts, value });
      } catch (error) {
        if (error instanceof LanternfishError) {
          frame({ id: command.id, result: "error", code: error.code, status: error.status, retryable: error.retryable, attempts: error.attempts });
        } else {
          frame({ id: command.id, result: "error", code: "protocol", status: 0, retryable: false, attempts: 0, detail: String(error) });
        }
      }
      return true;
    default:
      frame({ result: "error", code: "invalid_request", detail: "unknown command" });
      return true;
  }
}

async function main(): Promise<void> {
  for await (const piece of process.stdin) {
    input = Buffer.concat([input, piece]);
    while (input.length >= 4) {
      const length = input.readUInt32BE(0);
      if (length > 1 << 20) throw new Error("frame too large");
      if (input.length < 4 + length) break;
      const command = JSON.parse(input.subarray(4, 4 + length).toString("utf8"));
      input = input.subarray(4 + length);
      if (!(await handle(command))) process.exit(0);
    }
  }
}

main().catch((error: unknown) => {
  process.stderr.write(String(error) + "\n");
  process.exit(1);
});
