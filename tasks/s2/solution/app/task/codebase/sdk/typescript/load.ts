// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
declare const require: any;
declare const process: any;
import {Client} from "./client";
const readline = require("node:readline");
const {setImmediate} = require("node:timers");
const input = readline.createInterface({input:process.stdin, crlfDelay:Infinity});
let client: Client | undefined;
let pending = 0, draining = false;

function fatal(error: unknown) {
  process.stderr.write(String(error) + "\n");
  process.exit(1);
}
function output(frame: unknown, written?: () => void) {
  process.stdout.write(JSON.stringify(frame) + "\n", written);
}
function maybeDrained() {
  if (draining && pending === 0) {
    output({result:"drained"});
    input.close();
  }
}

async function invoke(shared: Client, command: any) {
  const wait = command.at_epoch_ms - Date.now();
  if (wait > 0) await new Promise(resolve => setTimeout(resolve, wait));
  const started = Date.now();
  let result;
  try { result = await shared.chat(command.args); }
  catch (error) { result = {result:"runtime_error", detail:String(error)}; }
  const completed = {id:command.id, started_epoch_ms:started, finished_epoch_ms:Date.now(), sdk_result:result};
  // Allow the next stdin poll before encoding a completed stream. Keep no
  // history of promises. Drain covers the asynchronous pipe writes as well.
  setImmediate(() => {
    output(completed, () => {
      pending--;
      maybeDrained();
    });
  });
}

process.stdout.on("error", fatal);
input.on("error", fatal);
input.on("line", (line: string) => {
  try {
    const command = JSON.parse(line);
    if (draining) throw new Error("command after drain");
    if (command.cmd === "connect") {
      if (client) throw new Error("one client per process");
      client = new Client(command.config);
      output({result:"connected"});
    } else if (command.cmd === "submit") {
      if (!client) throw new Error("connect first");
      pending++;
      invoke(client, command).catch(fatal);
    } else if (command.cmd === "drain") {
      draining = true;
      maybeDrained();
    } else throw new Error("unknown load command");
  } catch (error) { fatal(error); }
});
