// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Testee protocol adapter of sdk.md section 6 for the TypeScript SDK.
import {readSync, writeSync} from 'node:fs';
import {Client, configFrom} from './client';
import {NotImplementedError, TwinlakeError} from './errors';

const MAX_FRAME = 1 << 20;

function sleepSync(ms: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

function readSome(buffer: Uint8Array, offset: number, length: number): number {
  for (;;) {
    try {
      return readSync(0, buffer, offset, length, null);
    } catch (error) {
      if ((error as {code?: string}).code === 'EAGAIN') {
        sleepSync(5);
        continue;
      }
      throw error;
    }
  }
}

function readExact(count: number): Uint8Array | null {
  const buffer = new Uint8Array(count);
  let filled = 0;
  while (filled < count) {
    const n = readSome(buffer, filled, count - filled);
    if (n === 0) {
      return null;
    }
    filled += n;
  }
  return buffer;
}

function writeAll(data: Uint8Array): void {
  let written = 0;
  while (written < data.length) {
    written += writeSync(1, data.subarray(written));
  }
}

function send(value: unknown): void {
  const payload = new TextEncoder().encode(JSON.stringify(value));
  const header = new Uint8Array(4);
  new DataView(header.buffer).setUint32(0, payload.length);
  writeAll(header);
  writeAll(payload);
}

function decodeBase64(text: string): Uint8Array {
  const binary = atob(text);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    out[i] = binary.charCodeAt(i);
  }
  return out;
}

async function runOp(client: Client, op: string, args: Record<string, unknown>): Promise<Record<string, unknown>> {
  const text = (name: string): string => {
    const v = args[name];
    if (typeof v !== 'string') {
      throw new Error('argument ' + name + ' must be a string');
    }
    return v;
  };
  const optional = (name: string): string | undefined => (typeof args[name] === 'string' ? (args[name] as string) : undefined);
  switch (op) {
    case 'put_object':
      return client.putObject(text('namespace'), text('key'), decodeBase64(text('data_b64')), optional('idempotency_key'),
                              optional('traceparent'));
    case 'get_object':
      return client.getObject(text('namespace'), text('key'));
    case 'chat': {
      const temperature = typeof args['temperature'] === 'number' ? (args['temperature'] as number) : undefined;
      return client.chat(text('model'), args['messages'] as unknown[], args['max_tokens'] as number, text('seed'),
                         temperature, optional('request_id'), optional('idempotency_key'), optional('traceparent'));
    }
    case 'usage':
      return client.usage();
    case 'balance':
      return client.balance();
    case 'routes':
      return client.routeView();
    default:
      throw new Error('unknown op ' + op);
  }
}

async function main(): Promise<void> {
  let client: Client | null = null;
  for (;;) {
    const header = readExact(4);
    if (header === null) {
      return;
    }
    const length = new DataView(header.buffer).getUint32(0);
    if (length > MAX_FRAME) {
      process.exit(2);
    }
    const payload = readExact(length);
    if (payload === null) {
      return;
    }
    const command = JSON.parse(new TextDecoder('utf-8', {fatal: true}).decode(payload)) as Record<string, unknown>;
    const kind = command['cmd'];
    if (kind === 'hello') {
      send({lang: 'typescript', protocol: 'twl-sdk-testee-v1', sdk_version: '0.1.0-starter'});
    } else if (kind === 'configure') {
      client = new Client(configFrom(command['config'] as Record<string, unknown>));
      send({result: 'ok'});
    } else if (kind === 'close') {
      send({result: 'ok'});
      return;
    } else if (kind === 'op') {
      const id = command['id'];
      try {
        if (client === null) {
          throw new Error('configure first');
        }
        const value = await runOp(client, String(command['op']), (command['args'] || {}) as Record<string, unknown>);
        const attempts = value['_attempts'] === undefined ? [] : value['_attempts'];
        delete value['_attempts'];
        send({id, result: 'ok', value, attempts});
      } catch (error) {
        if (error instanceof TwinlakeError) {
          send({id, result: 'error', error: error.info, attempts: error.attempts});
        } else if (error instanceof NotImplementedError) {
          process.stderr.write('not implemented: ' + error.message + '\n');
          send({id, result: 'error', attempts: [], error: {code: 'NOT_IMPLEMENTED', definite: true, retryable: false,
                                                           http_status: null, region: null, epoch: null}});
        } else {
          throw error;
        }
      }
    } else {
      send({result: 'error', error: {code: 'BAD_COMMAND'}});
    }
  }
}

main().then(() => process.exit(0), (error: unknown) => {
  process.stderr.write('testee failure: ' + String(error) + '\n');
  process.exit(1);
});
