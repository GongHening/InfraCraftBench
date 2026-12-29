// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Error model of geo-api.md section 2 and the SDK's local codes (sdk.md section 5).

export interface ErrorInfo {
  code: string;
  definite: boolean;
  retryable: boolean;
  http_status: number | null;
  region: string | null;
  epoch: string | null;
}

export interface AttemptRecord {
  region: string | null;
  status: number | null;
  transport: string | null;
}

export class TwinlakeError extends Error {
  readonly info: ErrorInfo;
  attempts: AttemptRecord[] = [];

  constructor(info: ErrorInfo, message: string) {
    super(message);
    this.info = info;
  }
}

export class NotImplementedError extends Error {}

// code -> [HTTP status, definite, retryable]
const SERVER_CODES: Record<string, [number, boolean, boolean]> = {
  BAD_REQUEST: [400, true, false],
  UNAUTHENTICATED: [401, true, false],
  PERMISSION_DENIED: [403, true, false],
  NOT_FOUND: [404, true, false],
  VERSION_NOT_IN_REGION: [404, true, true],
  CONFLICT: [409, true, false],
  EPOCH_MISMATCH: [409, true, false],
  SWITCHOVER_PRECONDITION: [409, true, true],
  RESYNC_INCOMPLETE: [409, true, true],
  PRIMARY_ALIVE: [409, true, false],
  PAYLOAD_TOO_LARGE: [413, true, false],
  REGION_NOT_PRIMARY: [421, true, true],
  CHECKSUM_MISMATCH: [422, true, false],
  BLOB_MISSING: [422, true, false],
  QUOTA_EXCEEDED: [429, true, false],
  OVERLOADED: [429, true, true],
  SWITCHOVER_IN_PROGRESS: [503, true, true],
  REGION_FENCED: [503, true, true],
  NOT_SERVING: [503, true, true],
  UNAVAILABLE: [503, false, true],
  TIMEOUT: [504, false, true],
};

const LOCAL_CODES: Record<string, [boolean, boolean]> = {
  CONNECTION_REFUSED: [true, true],
  CONNECTION_LOST: [false, true],
  DEADLINE_EXCEEDED: [false, true],
  UNEXPECTED_RESPONSE: [false, false],
  NO_ROUTE: [true, true],
};

export function localError(code: string, region: string | null, message: string): TwinlakeError {
  const known = LOCAL_CODES[code];
  if (known === undefined) {
    throw new Error('unknown local error code ' + code);
  }
  return new TwinlakeError({code, definite: known[0], retryable: known[1], http_status: null, region, epoch: null}, message);
}

export function fromResponse(status: number, headers: Record<string, string>, body: Uint8Array,
                             region: string | null): TwinlakeError {
  const headerEpoch = headers['x-geo-epoch'] === undefined ? null : headers['x-geo-epoch'];
  const headerRegion = headers['x-geo-region'] === undefined ? region : headers['x-geo-region'];
  try {
    const document = JSON.parse(new TextDecoder('utf-8', {fatal: true}).decode(body)) as Record<string, unknown>;
    const error = document['error'] as Record<string, unknown>;
    const code = error['code'];
    if (typeof code !== 'string' || SERVER_CODES[code] === undefined) {
      throw new Error('unknown code');
    }
    const [expectedStatus, definite, retryable] = SERVER_CODES[code];
    if (expectedStatus !== status || error['definite'] !== definite || error['retryable'] !== retryable) {
      throw new Error('classification differs from the contract');
    }
    const epoch = typeof error['epoch'] === 'string' ? (error['epoch'] as string) : headerEpoch;
    return new TwinlakeError({code, definite, retryable, http_status: status, region: headerRegion, epoch},
                             String(error['message'] === undefined ? '' : error['message']));
  } catch (problem) {
    return new TwinlakeError({code: 'UNEXPECTED_RESPONSE', definite: false, retryable: false, http_status: status,
                              region: headerRegion, epoch: headerEpoch}, String(problem));
  }
}
