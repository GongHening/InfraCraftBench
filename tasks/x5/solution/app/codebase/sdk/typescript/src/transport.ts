// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Exactly one wire request. Logical redirects, retries and identity belong to the SDK.
import {request as send} from 'node:http';

export type TransportFailure = null | 'refused' | 'lost' | 'partial' | 'timeout';

export interface Outcome {
  url: string;
  status: number | null;
  headers: Record<string, string>;
  body: Uint8Array;
  transport: TransportFailure;
}

export function request(method: string, url: string, headers: Record<string, string>,
                        body: Uint8Array | null, timeoutMs: number): Promise<Outcome> {
  const outcome: Outcome = {url, status: null, headers: {}, body: new Uint8Array(0), transport: null};
  return new Promise(resolve => {
    let ended = false;
    const finish = (failure: TransportFailure): void => {
      if (ended) return;
      ended = true;
      clearTimeout(timer);
      outcome.transport = failure;
      resolve(outcome);
    };
    const wireHeaders = {...headers};
    if (body !== null) wireHeaders['Content-Length'] = String(body.length);
    const req = send(url, {method, headers: wireHeaders}, response => {
      outcome.status = response.statusCode ?? null;
      for (const [k,v] of Object.entries(response.headers)) {
        if (v !== undefined) outcome.headers[k] = Array.isArray(v) ? v.join(', ') : v;
      }
      const chunks: Uint8Array[] = [];
      let bytes = 0;
      response.on('data', chunk => { chunks.push(chunk); bytes += chunk.length; });
      response.on('end', () => {
        outcome.body = new Uint8Array(bytes);
        let offset = 0;
        for (const chunk of chunks) {
          outcome.body.set(chunk, offset);
          offset += chunk.length;
        }
        finish(null);
      });
      response.on('aborted', () => finish('partial'));
      response.on('error', () => finish('partial'));
    });
    req.on('error', error => {
      if (outcome.status !== null) finish('partial');
      else finish(error.code === 'ECONNREFUSED' ? 'refused' : 'lost');
    });
    const timer = setTimeout(() => {
      finish('timeout');
      req.destroy();
    }, Math.max(1, timeoutMs));
    req.end(body ?? undefined);
  });
}
