// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Load adapter: JSON lines on stdin, one shared Client, concurrent calls (sdk.md Section 3).
declare const require: any;
declare const process: any;
import { Client } from "./client";
import { chat, makeClient } from "./driver";

function emit(value: unknown): void {
  process.stdout.write(JSON.stringify(value) + "\n");
}

async function invoke(client: Client, command: any): Promise<void> {
  const wait = (command.at_epoch_ms ?? 0) - Date.now();
  if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait));
  const args = { ...command.args };
  const limit: number | undefined = command.abort_after_events;
  if (limit) {
    let seen = 0;
    args.on_event = () => ++seen < limit;
  }
  let result: unknown;
  try {
    result = await chat(client, command.id, args);
  } catch (error) {
    result = { id: command.id, result: "runtime_error", detail: String(error) };
  }
  emit({ id: command.id, sdk_result: result });
}

async function main(): Promise<void> {
  const readline = require("node:readline");
  let client: Client | undefined;
  const pending: Promise<void>[] = [];
  for await (const line of readline.createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    if (!line.trim()) continue;
    const command = JSON.parse(line);
    if (command.cmd === "connect") {
      client = makeClient(command.config);
      emit({ result: "connected" });
    } else if (command.cmd === "submit") {
      if (!client) throw new Error("connect first");
      pending.push(invoke(client, command));
    } else if (command.cmd === "drain") {
      await Promise.all(pending);
      emit({ result: "drained" });
      return;
    } else {
      throw new Error("unknown load command");
    }
  }
}

main().catch((error: unknown) => {
  process.stderr.write(String(error) + "\n");
  process.exit(1);
});
