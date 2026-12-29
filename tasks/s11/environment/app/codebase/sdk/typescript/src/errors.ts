// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Errors of the Fennel TypeScript SDK.

export class FennelError extends Error {
  code: string = "error";
  attempts: number;
  events: string[] | null;

  constructor(message: string, attempts = 1, events: string[] | null = null) {
    super(message);
    this.attempts = attempts;
    this.events = events;
  }
}

export class APIError extends FennelError {
  status: number;
  errorCode: string | null;
  definite: boolean;
  retryAfterMs: number | null;

  constructor(status: number, errorCode: string | null, message: string, definite: boolean, retryAfterMs: number | null, attempts: number) {
    super(`HTTP ${status} ${errorCode ?? ""}: ${message}`, attempts);
    this.code = "http_error";
    this.status = status;
    this.errorCode = errorCode;
    this.definite = definite;
    this.retryAfterMs = retryAfterMs;
  }
}

export class ConnectionError extends FennelError {
  constructor(message: string, attempts: number, events: string[] | null = null) {
    super(message, attempts, events);
    this.code = "connection";
  }
}

export class FennelTimeout extends FennelError {
  constructor(message: string, attempts: number, events: string[] | null = null) {
    super(message, attempts, events);
    this.code = "timeout";
  }
}

export class StreamError extends FennelError {
  constructor(message: string, attempts: number, events: string[] | null = null) {
    super(message, attempts, events);
    this.code = "stream_error";
  }
}
