// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// SDK testee: length-prefixed JSON frames on stdin/stdout (task/interfaces/sdk.md Section 2).
declare const process: any;
declare const Buffer: any;
import { ChatArgs, Client, Config, HalyardError } from "./client";

const VERSION = "2.3.0";

function stringify(value: any): any {
  if (typeof value === "number") return String(value);
  if (typeof value === "bigint") return value.toString();
  if (Array.isArray(value)) return value.map(stringify);
  if (value && typeof value === "object") {
    const out: Record<string, any> = {};
    for (const [k, v] of Object.entries(value)) out[k] = stringify(v);
    return out;
  }
  return value;
}

function usage(value: any): any {
  if (!value) return null;
  return { prompt_tokens: String(value.prompt_tokens), completion_tokens: String(value.completion_tokens), total_tokens: String(value.total_tokens) };
}

export async function chat(client: Client, id: any, args: ChatArgs): Promise<any> {
  try {
    const r = await client.chat(args);
    return { id, result: "ok", attempts: r.attempts, value: { text: r.text, finish_reason: r.finish_reason, usage: usage(r.usage),
      token_events: r.token_events, served: r.served, response_id: r.response_id, idempotency_key: r.idempotency_key, request_id: r.request_id } };
  } catch (error) {
    if (error instanceof HalyardError) return { id, result: "error", code: error.code, retryable: error.retryable, attempts: error.attempts, status: error.status };
    return { id, result: "runtime_error", detail: String(error) };
  }
}

export function makeClient(config: any): Client {
  const c: Config = { base_url: config.base_url, billing_url: config.billing_url, api_key: config.api_key, timeout_ms: config.timeout_ms,
    max_retries: config.max_retries, backoff_ms: config.backoff_ms, session: config.session };
  return new Client(c);
}

async function operation(client: Client, id: any, op: string, args: any): Promise<any> {
  if (op === "chat") return chat(client, id, args);
  try {
    if (op === "count_tokens") return { id, result: "ok", value: stringify(client.countPromptTokens(args.messages, args.release)) };
    if (op === "usage") return { id, result: "ok", value: stringify(await client.billingUsage(args)) };
    if (op === "records") return { id, result: "ok", value: stringify(await client.billingRecords(args)) };
    return { id, result: "error", code: "protocol", retryable: false, attempts: 0 };
  } catch (error) {
    if (error instanceof HalyardError) return { id, result: "error", code: error.code, retryable: false, attempts: 1, status: error.status };
    return { id, result: "runtime_error", detail: String(error) };
  }
}

async function main(): Promise<void> {
  let input = Buffer.alloc(0);
  let client: Client | undefined;
  for await (const piece of process.stdin) {
    input = Buffer.concat([input, piece]);
    while (input.length >= 4) {
      const length = input.readUInt32BE(0);
      if (length > 16 * 1024 * 1024) throw new Error("frame too large");
      if (input.length < length + 4) break;
      const command = JSON.parse(input.subarray(4, length + 4).toString("utf8"));
      input = input.subarray(length + 4);
      let reply: any;
      if (command.cmd === "hello") reply = { lang: "typescript", sdk_version: VERSION, features: ["chat", "count_tokens", "billing"] };
      else if (command.cmd === "connect") { client = makeClient(command.config); reply = { result: "ok" }; }
      else if (command.cmd === "close") { client = undefined; reply = { result: "ok" }; }
      else if (command.cmd === "bye") process.exit(0);
      else if (command.cmd === "op" && client) reply = await operation(client, command.id, command.op, command.args ?? {});
      else reply = { result: "runtime_error", detail: "unknown command or not connected" };
      const bytes = Buffer.from(JSON.stringify(reply), "utf8");
      const header = Buffer.alloc(4);
      header.writeUInt32BE(bytes.length);
      process.stdout.write(Buffer.concat([header, bytes]));
    }
  }
}

if (require.main === module) {
  main().catch((error: unknown) => {
    process.stderr.write(String(error) + "\n");
    process.exit(1);
  });
}

declare const require: any;
declare const module: any;
