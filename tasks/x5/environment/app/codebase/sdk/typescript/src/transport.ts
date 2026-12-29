// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// One HTTP attempt with the transport classification of sdk.md section 4.

export type TransportFailure = null | 'refused' | 'lost' | 'partial' | 'timeout';

export interface Outcome {
  url: string;
  status: number | null;
  headers: Record<string, string>;
  body: Uint8Array;
  transport: TransportFailure;
}

function classify(error: unknown, aborted: boolean): TransportFailure {
  if (aborted) {
    return 'timeout';
  }
  const cause = (error as {cause?: {code?: string}}).cause;
  if (cause !== undefined && cause !== null && cause.code === 'ECONNREFUSED') {
    return 'refused';
  }
  return 'lost';
}

export async function request(method: string, url: string, headers: Record<string, string>,
                              body: Uint8Array | null, timeoutMs: number): Promise<Outcome> {
  const outcome: Outcome = {url, status: null, headers: {}, body: new Uint8Array(0), transport: null};
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), Math.max(1, Math.floor(timeoutMs)));
  try {
    let response: Response;
    try {
      response = await fetch(url, {
        method,
        headers,
        body: body === null ? undefined : (body as unknown as BodyInit),
        signal: controller.signal,
        redirect: 'manual',
      });
    } catch (error) {
      outcome.transport = classify(error, controller.signal.aborted);
      return outcome;
    }
    outcome.status = response.status;
    response.headers.forEach((value: string, name: string) => {
      outcome.headers[name.toLowerCase()] = value;
    });
    try {
      outcome.body = new Uint8Array(await response.arrayBuffer());
    } catch (error) {
      outcome.transport = controller.signal.aborted ? 'timeout' : 'partial';
    }
    return outcome;
  } finally {
    clearTimeout(timer);
  }
}
