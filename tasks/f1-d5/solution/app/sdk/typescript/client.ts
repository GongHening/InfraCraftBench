// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import { createConnection, Socket } from 'node:net';
import { decodeFrame, encodeBytes, encodeFrame, MAX_FRAME, uint64 } from './codec';

export type Endpoints = {
    services: { kv: string[]; control?: string[] };
};
export type Config = { endpoints?: Endpoints; timeout_ms?: number; max_retries?: number };

const magic = 0x4b56;
const opcodes = { ping: 2, get: 16, put: 17, delete: 18, scan: 19, stats: 32 } as const;
type Operation = keyof typeof opcodes;
const statuses = [
    'OK', 'NOT_FOUND', 'VERSION_MISMATCH', 'BAD_REQUEST', 'FRAME_TOO_LARGE', 'KEY_TOO_LARGE',
    'VALUE_TOO_LARGE', 'UNSUPPORTED', 'OVERLOADED', 'NO_SPACE', 'INTERNAL', 'UNAVAILABLE',
    'NOT_LEADER', 'TIMEOUT', 'SESSION_EXPIRED', 'WRONG_SHARD',
];
const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

function combine(...parts: Uint8Array[]): Uint8Array {
    const bytes = new Uint8Array(parts.reduce((size, part) => size + part.length, 0));
    let offset = 0;
    for (const part of parts) {
        bytes.set(part, offset);
        offset += part.length;
    }
    return bytes;
}

function encodeU64(value: bigint): Uint8Array {
    const raw = new Uint8Array(8);
    new DataView(raw.buffer).setBigUint64(0, value);
    return raw;
}

function encodeU32(value: number): Uint8Array {
    const raw = new Uint8Array(4);
    new DataView(raw.buffer).setUint32(0, value);
    return raw;
}

function stringValue(value: unknown): string {
    if (typeof value !== 'string') throw new Error('expected string argument');
    return value;
}

function toBase64(bytes: Uint8Array): string {
    let binary = '';
    for (let offset = 0; offset < bytes.length; offset += 16384) {
        binary += String.fromCharCode(...bytes.subarray(offset, offset + 16384));
    }
    return btoa(binary);
}

class Reader {
    private offset = 0;
    private readonly view: DataView;

    constructor(private readonly bytes: Uint8Array) {
        this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    }

    u8(): number { return this.view.getUint8(this.offset++); }
    u16(): number { const n = this.view.getUint16(this.offset); this.offset += 2; return n; }
    u32(): number { const n = this.view.getUint32(this.offset); this.offset += 4; return n; }
    u64(): bigint { const n = this.view.getBigUint64(this.offset); this.offset += 8; return n; }

    blob(): Uint8Array {
        const size = this.u32();
        if (size > this.bytes.length - this.offset) throw new Error('truncated field');
        const result = this.bytes.subarray(this.offset, this.offset + size);
        this.offset += size;
        return result;
    }

    done(): void {
        if (this.offset !== this.bytes.length) throw new Error('trailing response bytes');
    }
}

class TransportError extends Error {
    constructor(readonly status: 'TIMEOUT' | 'UNAVAILABLE') { super(status); }
}

class Connection {
    private buffer: Uint8Array = new Uint8Array(0);
    private closed = false;
    private notify?: () => void;

    constructor(readonly socket: Socket) {
        socket.setNoDelay(true);
        socket.on('data', (data) => {
            this.buffer = combine(this.buffer, data);
            this.notify?.();
        });
        const ended = () => {
            this.closed = true;
            this.notify?.();
        };
        socket.on('end', ended).on('close', ended).on('error', ended);
    }

    async read(deadline: number): Promise<Uint8Array> {
        for (;;) {
            if (this.buffer.length >= 4) {
                const size = new DataView(this.buffer.buffer, this.buffer.byteOffset).getUint32(0);
                if (size < 14 || size > MAX_FRAME) throw new Error('invalid response frame length');
                if (this.buffer.length >= size + 4) {
                    const frame = this.buffer.slice(0, size + 4);
                    this.buffer = this.buffer.slice(size + 4);
                    return frame;
                }
            }
            if (this.closed) throw new TransportError('UNAVAILABLE');
            await new Promise<void>((resolve, reject) => {
                const timer = setTimeout(() => {
                    this.notify = undefined;
                    reject(new TransportError('TIMEOUT'));
                }, Math.max(0, deadline - performance.now()));
                this.notify = () => {
                    this.notify = undefined;
                    clearTimeout(timer);
                    resolve();
                };
            });
        }
    }
}

function requestFields(op: Operation, args: Record<string, unknown>) {
    const parts: Uint8Array[] = [];
    let flags = 0;
    const used = new Set<string>();
    const blobs = { get: ['key'], put: ['key', 'value'], delete: ['key'], scan: ['start', 'end'], stats: [], ping: [] };
    const blob = (key: string) => {
        const encoded = stringValue(args[key]);
        const bytes = Uint8Array.from(atob(encoded), (ch) => ch.charCodeAt(0));
        if (toBase64(bytes) !== encoded) throw new Error('invalid base64');
        parts.push(encodeBytes(bytes));
        used.add(key);
    };
    for (const key of blobs[op]) blob(key);
    if (op === 'scan') {
        const limit = args.limit;
        if (typeof limit !== 'number' || !Number.isInteger(limit) || limit < 1 || limit > 1000) {
            throw new Error('invalid scan limit');
        }
        parts.push(encodeU32(limit));
        used.add('limit');
        blob('cursor');
    }
    const write = op === 'put' || op === 'delete';
    const number = (key: string, bit: number, allowed: boolean) => {
        if (allowed && Object.hasOwn(args, key)) {
            parts.push(encodeU64(uint64(stringValue(args[key]))));
            flags |= bit;
            used.add(key);
        }
    };
    if (Object.hasOwn(args, 'client_id') !== Object.hasOwn(args, 'seq')) throw new Error('incomplete session');
    number('expected_version', 1, write);
    number('ttl_ms', 2, op === 'put');
    number('client_id', 4, write);
    number('seq', 4, write);
    let epoch: bigint | undefined;
    if (op !== 'ping' && op !== 'stats' && Object.hasOwn(args, 'route_epoch')) {
        epoch = uint64(stringValue(args.route_epoch));
        used.add('route_epoch');
    }
    if (used.size !== Object.keys(args).length) throw new Error('unknown operation field');
    return { flags, epoch, body: combine(...parts) };
}

type Reply = { status: string; hint?: string; epoch?: bigint; value?: Record<string, unknown> };

function readReply(op: Operation, body: Uint8Array): Reply {
    const input = new Reader(body);
    const status = statuses[input.u16()];
    if (!status) throw new Error('unknown KVP status');
    const reply: Reply = { status };
    if (status !== 'OK') {
        input.blob();
        if (status === 'WRONG_SHARD') reply.epoch = input.u64();
        if (status === 'NOT_LEADER' || status === 'WRONG_SHARD') reply.hint = decoder.decode(input.blob());
    } else {
        const value: Record<string, unknown> = {};
        if (op === 'get' || op === 'put' || op === 'delete') value.version = input.u64().toString();
        if (op === 'get') value.value = toBase64(input.blob());
        if (op === 'scan') {
            const count = input.u32();
            if (count > 1000) throw new Error('invalid scan count');
            value.entries = Array.from({ length: count }, () => ({
                key: toBase64(input.blob()), version: input.u64().toString(), value: toBase64(input.blob()),
            }));
            value.cursor = toBase64(input.blob());
        }
        if (op === 'stats') {
            for (const key of ['live_keys', 'used_bytes', 'capacity_bytes', 'connections']) {
                value[key] = input.u64().toString();
            }
        }
        reply.value = value;
    }
    input.done();
    return reply;
}

export class Client {
    private conn?: Connection;
    private address: string;
    private requestId = 0n;
    private epoch?: bigint;
    private route = false;

    private constructor(private readonly endpoints: Endpoints, private readonly timeout: number,
                        private readonly retries: number) {
        this.address = endpoints.services.kv[0];
        if (!this.address ||
            !Number.isInteger(timeout) || timeout <= 0 || !Number.isInteger(retries) || retries < 0) {
            throw new Error('invalid endpoint or retry configuration');
        }
    }

    static async connect(endpoints: Endpoints, config: Config): Promise<Client> {
        const client = new Client(config.endpoints ?? endpoints, config.timeout_ms ?? 5000, config.max_retries ?? 3);
        await client.open(performance.now() + client.timeout);
        return client;
    }

    close(): void {
        this.conn?.socket.destroy();
        this.conn = undefined;
    }

    private async open(deadline: number): Promise<void> {
        const separator = this.address.lastIndexOf(':');
        const host = this.address.slice(0, separator).replace(/^\[|\]$/g, '');
        const port = Number(this.address.slice(separator + 1));
        const socket = createConnection({ host, port });
        this.conn = new Connection(socket);
        try {
            await new Promise<void>((resolve, reject) => {
                const timer = setTimeout(() => reject(new TransportError('TIMEOUT')),
                                         Math.max(0, deadline - performance.now()));
                socket.once('connect', () => { clearTimeout(timer); resolve(); });
                socket.once('error', () => { clearTimeout(timer); reject(new TransportError('UNAVAILABLE')); });
            });
            const body = combine(Uint8Array.of(1, 1), encodeU64(31n),
                                 encodeBytes(encoder.encode('infracraftbench')));
            const reply = new Reader(await this.exchange(1, 0, body, deadline, () => undefined));
            if (reply.u16() !== 0) throw new Error('HELLO rejected');
            const selected = reply.u8();
            if (selected !== 1) throw new Error('invalid selected protocol');
            this.route = (reply.u64() & 16n) !== 0n;
            if (reply.u32() !== MAX_FRAME) throw new Error('invalid negotiated frame limit');
            reply.blob();
            reply.done();
        } catch (error) {
            this.close();
            throw error;
        }
    }

    private async exchange(opcode: number, flags: number, body: Uint8Array, deadline: number,
                           sent: () => void): Promise<Uint8Array> {
        if (performance.now() >= deadline) throw new TransportError('TIMEOUT');
        const conn = this.conn;
        if (!conn) throw new TransportError('UNAVAILABLE');
        const requestId = ++this.requestId;
        conn.socket.write(encodeFrame({ magic, version: 1, opcode, flags, requestId }, body));
        sent();
        const { header, body: response } = decodeFrame(await conn.read(deadline));
        if (header.magic !== magic || header.version !== 1 || header.opcode !== (opcode | 128) ||
            header.flags !== 0 || header.requestId !== requestId) throw new Error('invalid response identity');
        return response;
    }

    private redirect(address?: string): void {
        if (address && address !== this.address) {
            this.close();
            this.address = address;
        }
    }

    private async refresh(reply: Reply, deadline: number): Promise<boolean> {
        for (const endpoint of this.endpoints.services.control ?? []) {
            const time = deadline - performance.now();
            if (time <= 0) break;
            const cancel = new AbortController();
            const timer = setTimeout(() => cancel.abort(), time);
            try {
                const response = await fetch('http://' + endpoint + '/admin/v1/shards', {
                    signal: cancel.signal,
                });
                if (!response.ok) continue;
                const routeTable = await response.json() as { epoch: string };
                for (const candidate of [uint64(routeTable.epoch), reply.epoch]) {
                    if (candidate !== undefined && (this.epoch === undefined || candidate > this.epoch)) this.epoch = candidate;
                }
                this.redirect(reply.hint);
                return true;
            } catch {
                // A failed control endpoint does not invalidate other entries.
            } finally {
                clearTimeout(timer);
            }
        }
        return false;
    }

    async operation(id: unknown, name: string, args: Record<string, unknown>): Promise<Record<string, unknown>> {
        if (!Object.hasOwn(opcodes, name)) throw new Error('unknown operation');
        const op = name as Operation;
        const request = requestFields(op, args);
        const safe = (op !== 'put' && op !== 'delete') || (request.flags & 4) !== 0;
        let deadline = performance.now() + this.timeout;
        let routeBudget = false;
        let attempts = 0;
        let exchanges = 0;
        for (;;) {
            exchanges++;
            let reply: Reply;
            let transportFailed = false;
            try {
                if (!this.conn) await this.open(deadline);
                const epoch = this.route && op !== 'ping' && op !== 'stats' ? request.epoch ?? this.epoch : undefined;
                const body = epoch === undefined ? request.body : combine(request.body, encodeU64(epoch));
                const flags = epoch === undefined ? request.flags : request.flags | 8;
                reply = readReply(op, await this.exchange(opcodes[op], flags, body, deadline, () => { attempts++; }));
            } catch (error) {
                this.close();
                transportFailed = true;
                reply = { status: error instanceof TransportError ? error.status : 'INTERNAL' };
            }
            const status = reply.status;
            if (status === 'OK') return { id, result: 'ok', attempts, value: reply.value };
            const retryable = ['OVERLOADED', 'NOT_LEADER', 'WRONG_SHARD'].includes(status) ||
                safe && ['UNAVAILABLE', 'TIMEOUT'].includes(status);
            const failure = { id, result: 'error', code: status, attempts, retryable };
            if (!retryable || exchanges > this.retries || performance.now() >= deadline) return failure;
            if (status === 'WRONG_SHARD') {
                if (!routeBudget) {
                    deadline = Math.min(deadline, performance.now() + 2000);
                    routeBudget = true;
                }
                if (!await this.refresh(reply, deadline)) return failure;
            } else if (status === 'NOT_LEADER') {
                this.redirect(reply.hint);
            } else if (status === 'OVERLOADED' || transportFailed) {
                await new Promise((resolve) => setTimeout(resolve, Math.min(12, Math.max(0, deadline - performance.now()))));
            }
        }
    }
}
