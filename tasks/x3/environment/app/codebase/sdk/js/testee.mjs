// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// sdk-testee for the JavaScript SDK: length-prefixed JSON frames on stdin/stdout (sdk.md).
import { Client, SDKError, SDK_VERSION } from './client.mjs';

function normalize(value) {
  if (Array.isArray(value)) return value.map(normalize);
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, normalize(v)]));
  }
  if (typeof value === 'bigint') return value.toString();
  if (typeof value === 'number' && Number.isInteger(value)) return String(value);
  return value;
}

function writeFrame(value) {
  const data = Buffer.from(JSON.stringify(value), 'utf8');
  const prefix = Buffer.alloc(4);
  prefix.writeUInt32BE(data.length, 0);
  return new Promise((resolve, reject) => {
    process.stdout.write(Buffer.concat([prefix, data]), (error) => (error ? reject(error) : resolve()));
  });
}

async function* frames(stream) {
  let buffer = Buffer.alloc(0);
  for await (const chunk of stream) {
    buffer = Buffer.concat([buffer, chunk]);
    while (buffer.length >= 4) {
      const size = buffer.readUInt32BE(0);
      if (size === 0 || size > 4194304) throw new Error('invalid frame size');
      if (buffer.length < 4 + size) break;
      yield JSON.parse(buffer.subarray(4, 4 + size).toString('utf8'));
      buffer = buffer.subarray(4 + size);
    }
  }
}

function errorFrame(id, error) {
  const frame = { result: 'error', code: error.code, retryable: error.retryable, attempts: error.attempts,
    http_status: error.httpStatus };
  if (id !== undefined) frame.id = id;
  return frame;
}

async function main() {
  let client = null;
  for await (const frame of frames(process.stdin)) {
    if (frame.cmd === 'hello') {
      await writeFrame({ lang: 'javascript', sdk_version: SDK_VERSION });
    } else if (frame.cmd === 'connect') {
      try {
        client = new Client(frame.config ?? {});
        await writeFrame({ result: 'ok' });
      } catch (e) {
        await writeFrame(errorFrame(undefined, e instanceof SDKError ? e : new SDKError('INVALID_ARGUMENT', false, 0)));
      }
    } else if (frame.cmd === 'close') {
      client = null;
      await writeFrame({ result: 'ok' });
    } else if (frame.cmd === 'bye') {
      await writeFrame({ result: 'ok' });
      return;
    } else if (frame.cmd === 'op') {
      try {
        if (!client) throw new SDKError('INVALID_STATE', false, 0);
        const [value, attempts, status] = await client.call(frame.op, frame.args ?? {});
        await writeFrame({ id: frame.id, result: 'ok', value: normalize(value), attempts, http_status: status });
      } catch (e) {
        await writeFrame(errorFrame(frame.id, e instanceof SDKError ? e : new SDKError('PROTOCOL', false, 0)));
      }
    } else {
      await writeFrame(errorFrame(undefined, new SDKError('INVALID_ARGUMENT', false, 0)));
    }
  }
}

main().then(() => process.exit(0), () => process.exit(1));
