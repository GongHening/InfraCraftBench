// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
declare module 'node:fs' {
    export function readSync(fd: number, buffer: Uint8Array, offset: number, length: number, position: null): number;
    export function writeSync(fd: number, buffer: Uint8Array): number;
    export function readFileSync(path: string, encoding: 'utf8'): string;
}

declare module 'node:net' {
    export interface Socket {
        on(name: 'data', callback: (buffer: Uint8Array) => void): Socket;
        on(name: 'error', callback: () => void): Socket;
        on(name: 'end' | 'close', callback: () => void): Socket;
        once(name: 'connect' | 'error', callback: () => void): Socket;
        setNoDelay(enabled: boolean): Socket;
        write(buffer: Uint8Array): boolean;
        destroy(): void;
    }
    export function createConnection(options: { host: string; port: number }): Socket;
}

declare const process: { argv: string[]; exitCode?: number };
