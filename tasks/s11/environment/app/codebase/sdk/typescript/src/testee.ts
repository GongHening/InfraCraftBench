// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// sdk-testee for the TypeScript SDK (interfaces/sdk.md Section 4): JSON lines on stdin and stdout.

declare const require: any;
declare const process: any;

import { ChatBody, FennelClient } from "./client";
import { FennelError } from "./errors";
import { SDK_VERSION } from "./index";

const readline = require("readline");

let client: FennelClient | null = null;

function usageStrings(usage: any): Record<string, string> | null {
  if (!usage) {
    return null;
  }
  const out: Record<string, string> = {};
  for (const key of ["prompt_tokens", "completion_tokens", "total_tokens"]) {
    if (usage[key] !== undefined) {
      out[key] = String(usage[key]);
    }
  }
  return out;
}

function failure(cmd: any, error: unknown): any {
  if (error instanceof FennelError) {
    const e = error as FennelError & { status?: number; errorCode?: string | null };
    return { id: cmd.id, result: "error", code: e.code, status: e.status ?? null, error_code: e.errorCode ?? null, events: e.events, attempts: e.attempts };
  }
  return { id: cmd.id, result: "error", code: "stream_error", status: null, error_code: null, events: null, attempts: 0, detail: String(error) };
}

async function chat(cmd: any): Promise<any> {
  const sdk = client;
  if (sdk === null) {
    return { id: cmd.id, result: "error", code: "connection", status: null, error_code: "not_configured", events: null, attempts: 0 };
  }
  const body: ChatBody = { ...cmd.body };
  if (cmd.body.seed !== undefined && cmd.body.seed !== null) {
    body.seed = BigInt(cmd.body.seed);
  }
  const requestId: string | undefined = cmd.request_id ?? undefined;
  if (!body.stream) {
    try {
      const done = await sdk.chat.create(body, requestId);
      return { id: cmd.id, result: "ok", request_id: done.requestId, events: null, content: done.content, finish_reason: done.finishReason, usage: usageStrings(done.usage), attempts: done.attempts };
    } catch (error) {
      return failure(cmd, error);
    }
  }
  const stream = sdk.chat.stream(body, requestId);
  const events: string[] = [];
  try {
    for await (const text of stream) {
      events.push(text);
      if (cmd.cancel_after_events !== null && cmd.cancel_after_events !== undefined && events.length >= cmd.cancel_after_events) {
        stream.cancel();
        return { id: cmd.id, result: "cancelled", events, attempts: stream.attempts };
      }
    }
  } catch (error) {
    return failure(cmd, error);
  }
  return { id: cmd.id, result: "ok", request_id: stream.requestId, events, content: null, finish_reason: stream.finishReason, usage: usageStrings(stream.usage), attempts: stream.attempts };
}

async function handle(cmd: any): Promise<any> {
  switch (cmd.cmd) {
    case "hello":
      return { ok: true, lang: "typescript", sdk_version: SDK_VERSION };
    case "configure":
      client = new FennelClient({
        baseUrl: cmd.base_url,
        apiKey: cmd.api_key,
        maxRetries: cmd.max_retries ?? undefined,
        idleTimeoutMs: cmd.idle_timeout_ms ?? undefined,
      });
      return { ok: true };
    case "chat":
      return chat(cmd);
    case "bye":
      return { ok: true };
    default:
      return { ok: false, error: "unknown command" };
  }
}

async function main(): Promise<void> {
  const lines = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const line of lines) {
    if (!String(line).trim()) {
      continue;
    }
    const cmd = JSON.parse(String(line));
    const answer = await handle(cmd);
    process.stdout.write(JSON.stringify(answer) + "\n");
    if (cmd.cmd === "bye") {
      process.exit(0);
    }
  }
}

main().catch((error: unknown) => {
  process.stderr.write(String(error) + "\n");
  process.exit(1);
});
