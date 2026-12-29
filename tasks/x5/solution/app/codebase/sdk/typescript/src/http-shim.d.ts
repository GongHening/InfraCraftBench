// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Offline declarations for the one-shot Node HTTP client.
declare module 'node:http' {
  interface IncomingMessage {
    headers: Record<string, string | string[] | undefined>;
    statusCode?: number;
    on(event: 'data', listener: (chunk: Uint8Array) => void): this;
    on(event: 'end' | 'aborted', listener: () => void): this;
    on(event: 'error', listener: (err: Error) => void): this;
  }
  interface ClientRequest {
    on(event: 'error', listener: (err: Error & {code?: string}) => void): this;
    destroy(): void;
    end(body?: Uint8Array): void;
  }
  export function request(url: string, options: {method: string; headers: Record<string, string>},
                          callback: (response: IncomingMessage) => void): ClientRequest;
}
