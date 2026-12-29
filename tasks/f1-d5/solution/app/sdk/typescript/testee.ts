// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import { readFileSync, readSync, writeSync } from 'node:fs';
import { Client, Config, Endpoints } from './client';
import { MAX_FRAME } from './codec';

function exact(n: number): Uint8Array {
    const bytes = new Uint8Array(n);
    let offset = 0;
    while (offset < n) {
        const length = readSync(0, bytes, offset, n - offset, null);
        if (!length) throw new Error('adapter stream ended');
        offset += length;
    }
    return bytes;
}

function writeAll(bytes: Uint8Array): void {
    let offset = 0;
    while (offset < bytes.length) offset += writeSync(1, bytes.subarray(offset));
}

function send(value: unknown): void {
    const payload = new TextEncoder().encode(JSON.stringify(value));
    const length = new Uint8Array(4);
    new DataView(length.buffer).setUint32(0, payload.length);
    writeAll(length);
    writeAll(payload);
}

type Command = {
    cmd: string;
    id: unknown;
    op: string;
    args: Record<string, unknown>;
    config: Config;
};

function readCommand(): Command {
    const size = new DataView(exact(4).buffer).getUint32(0);
    if (size > MAX_FRAME) throw new Error('oversize adapter command');
    return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(exact(size))) as Command;
}

async function main(): Promise<void> {
    const flag = process.argv.indexOf('--endpoints');
    if (flag < 0 || !process.argv[flag + 1]) throw new Error('missing endpoints');
    const endpoints = JSON.parse(readFileSync(process.argv[flag + 1], 'utf8')) as Endpoints;
    let client: Client | undefined;
    try {
        for (;;) {
            let cmd: Command;
            try {
                cmd = readCommand();
            } catch {
                return;
            }
            try {
                if (cmd.cmd === 'hello') {
                    send({ lang: 'typescript', sdk_version: '1.0.0', optional_features: [] });
                } else if (cmd.cmd === 'connect') {
                    client?.close();
                    client = await Client.connect(endpoints, cmd.config || {});
                    send({ result: 'ok' });
                } else if (cmd.cmd === 'op' && client) {
                    send(await client.operation(cmd.id, cmd.op, cmd.args));
                } else if (cmd.cmd === 'close' || cmd.cmd === 'bye') {
                    client?.close();
                    client = undefined;
                    send({ result: 'ok' });
                } else {
                    throw new Error('unsupported adapter command');
                }
            } catch {
                send({ id: cmd.id, result: 'runtime_error', detail: 'invalid command or connection' });
            }
            if (cmd.cmd === 'bye') return;
        }
    } finally {
        client?.close();
    }
}

main().catch(() => { process.exitCode = 2; });
