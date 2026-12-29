// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Exact 64-bit integers, digests and route document parsing. Never convert 64-bit values to Number.
import {createHash} from 'node:crypto';

const U64 = /^(0|[1-9][0-9]{0,19})$/;
const I64 = /^(0|-?[1-9][0-9]{0,18})$/;
export const U64_MAX = 18446744073709551615n;
export const REGIONS: readonly string[] = ['east', 'west'];

export function parseU64(text: unknown): bigint {
  if (typeof text !== 'string' || !U64.test(text)) {
    throw new Error('not a canonical unsigned decimal: ' + String(text));
  }
  const value = BigInt(text);
  if (value > U64_MAX) {
    throw new Error('unsigned 64-bit overflow');
  }
  return value;
}

export function parseI64(text: unknown): bigint {
  if (typeof text !== 'string' || !I64.test(text)) {
    throw new Error('not a canonical signed decimal: ' + String(text));
  }
  const value = BigInt(text);
  if (value < -(2n ** 63n) || value >= 2n ** 63n) {
    throw new Error('signed 64-bit overflow');
  }
  return value;
}

export function isCanonicalDecimal(text: unknown): boolean {
  return typeof text === 'string' && (U64.test(text) || I64.test(text));
}

export function sha256Hex(data: Uint8Array): string {
  return createHash('sha256').update(data).digest('hex');
}

export interface AliasEntry {
  ref: string | null;
  weight: number;
  serving: boolean;
}

export interface RouteDocument {
  epoch: bigint;
  primary: string;
  issuedBy: string;
  ttlMs: number;
  api: Record<string, string[]>;
  healthy: Record<string, boolean>;
  acceptingWrites: Record<string, boolean>;
  aliases: Record<string, Record<string, AliasEntry>>;
}

function field(value: unknown, name: string): unknown {
  if (typeof value !== 'object' || value === null || !(name in value)) {
    throw new Error('missing field ' + name);
  }
  return (value as Record<string, unknown>)[name];
}

export function parseRouteDocument(value: unknown): RouteDocument {
  if (field(value, 'format') !== 'twl-routes-v1') {
    throw new Error('not a twl-routes-v1 document');
  }
  const epoch = parseU64(field(value, 'epoch'));
  if (epoch === 0n) {
    throw new Error('epoch 0 is invalid');
  }
  const primary = field(value, 'primary');
  const issuedBy = field(value, 'issued_by');
  const ttl = field(value, 'ttl_ms');
  if (typeof primary !== 'string' || !REGIONS.includes(primary) || typeof issuedBy !== 'string' ||
      !REGIONS.includes(issuedBy)) {
    throw new Error('unknown region');
  }
  if (typeof ttl !== 'number' || !Number.isInteger(ttl) || ttl < 500 || ttl > 5000) {
    throw new Error('ttl_ms outside [500, 5000]');
  }
  const api: Record<string, string[]> = {};
  const healthy: Record<string, boolean> = {};
  const acceptingWrites: Record<string, boolean> = {};
  const regions = field(value, 'regions');
  for (const region of REGIONS) {
    const entry = field(regions, region);
    const urls = field(entry, 'api');
    if (!Array.isArray(urls) || urls.length === 0 || !urls.every((u) => typeof u === 'string' && u.startsWith('http'))) {
      throw new Error('region api must be a nonempty URL list');
    }
    const isHealthy = field(entry, 'healthy');
    const accepts = field(entry, 'accepting_writes');
    if (typeof isHealthy !== 'boolean' || typeof accepts !== 'boolean') {
      throw new Error('region flags must be booleans');
    }
    api[region] = urls as string[];
    healthy[region] = isHealthy;
    acceptingWrites[region] = accepts;
  }
  const aliases: Record<string, Record<string, AliasEntry>> = {};
  const aliasTable = field(value, 'aliases');
  if (typeof aliasTable !== 'object' || aliasTable === null) {
    throw new Error('aliases must be an object');
  }
  for (const [alias, perRegion] of Object.entries(aliasTable as Record<string, unknown>)) {
    aliases[alias] = {};
    for (const region of REGIONS) {
      const item = field(perRegion, region);
      const weight = field(item, 'weight');
      const serving = field(item, 'serving');
      const ref = (item as Record<string, unknown>)['ref'];
      if (typeof weight !== 'number' || !Number.isInteger(weight) || weight < 0 || weight > 100 ||
          typeof serving !== 'boolean') {
        throw new Error('alias entry weight/serving');
      }
      aliases[alias][region] = {ref: typeof ref === 'string' ? ref : null, weight, serving};
    }
  }
  return {epoch, primary, issuedBy, ttlMs: ttl, api, healthy, acceptingWrites, aliases};
}
