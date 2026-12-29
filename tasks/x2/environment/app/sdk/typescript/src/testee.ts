// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// SDK testee skeleton for TypeScript/Node.js (task/interfaces/sdk.md section 7).
// The frame protocol is implemented; every SDK operation answers not_implemented. Build a real
// SDK (retries, sessions, BigInt-safe values, byte offsets, SSE) and dispatch to it here.
import { readSync, writeSync } from 'node:fs';

const MAX_FRAME = 16 * 1024 * 1024;
const SDK_VERSION = '0.0.0-skeleton';

type Frame = { [key: string]: unknown };

function readExact(size: number): Uint8Array {
  const buffer = new Uint8Array(size);
  let offset = 0;
  while (offset < size) {
    const read = readSync(0, buffer, offset, size - offset, null);
    if (read === 0) {
      throw new Error('stdin closed');
    }
    offset += read;
  }
  return buffer;
}

function writeAll(data: Uint8Array): void {
  let offset = 0;
  while (offset < data.length) {
    offset += writeSync(1, data.subarray(offset));
  }
}

function readFrame(): Frame {
  const head = readExact(4);
  const size = new DataView(head.buffer, head.byteOffset, 4).getUint32(0, false);
  if (size > MAX_FRAME) {
    throw new Error('frame too large');
  }
  const text = new TextDecoder('utf-8', { fatal: true }).decode(readExact(size));
  return JSON.parse(text) as Frame;
}

function writeFrame(value: Frame): void {
  const body = new TextEncoder().encode(JSON.stringify(value));
  const head = new Uint8Array(4);
  new DataView(head.buffer).setUint32(0, body.length, false);
  writeAll(head);
  writeAll(body);
}

function main(): void {
  for (;;) {
    let frame: Frame;
    try {
      frame = readFrame();
    } catch {
      return;
    }
    const cmd = frame['cmd'];
    if (cmd === 'hello') {
      writeFrame({ lang: 'typescript', sdk_version: SDK_VERSION, features: [] });
    } else if (cmd === 'connect') {
      writeFrame({ result: 'ok' });
    } else if (cmd === 'op') {
      writeFrame({ id: frame['id'], result: 'error', kind: 'not_implemented', code: '', retryable: false, attempts: 0 });
    } else if (cmd === 'close' || cmd === 'bye') {
      writeFrame({ result: 'ok' });
      if (cmd === 'bye') {
        return;
      }
    } else {
      writeFrame({ result: 'error', kind: 'protocol', code: '', retryable: false, attempts: 0 });
    }
  }
}

main();
