// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Minimal declarations of the Node built-ins used by the SDK (no @types/node is available offline).
declare module 'node:fs' {
  export function readSync(fd: number, buffer: Uint8Array, offset: number, length: number, position: null): number;
  export function writeSync(fd: number, buffer: Uint8Array): number;
}
declare module 'node:crypto' {
  interface Hash {
    update(data: Uint8Array | string): Hash;
    digest(encoding: 'hex'): string;
  }
  export function createHash(algorithm: string): Hash;
  export function randomUUID(): string;
}
declare const process: {
  exit(code?: number): never;
  stderr: { write(text: string): boolean };
  argv: string[];
};
