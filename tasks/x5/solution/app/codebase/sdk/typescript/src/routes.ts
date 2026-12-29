// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Monotonic route cache and serving-region selection (sdk.md sections 3-4).
import {TwinlakeError, localError} from './errors';
import {request} from './transport';
import {RouteDocument, parseRouteDocument} from './wire';

export async function fetchDocument(baseUrl: string, apiKey: string, timeoutMs: number): Promise<RouteDocument | null> {
  const outcome = await request('GET', baseUrl.replace(/\/+$/, '') + '/geo/v1/routes',
                                {Authorization: 'Bearer ' + apiKey, Accept: 'application/json'}, null, timeoutMs);
  if (outcome.transport !== null || outcome.status !== 200) {
    return null;
  }
  try {
    return parseRouteDocument(JSON.parse(new TextDecoder('utf-8', {fatal: true}).decode(outcome.body)));
  } catch {
    return null;
  }
}

export class RouteCache {
  readonly seeds: string[];
  readonly apiKey: string;
  document: RouteDocument | null = null;

  private refreshAt = 0;

  constructor(seeds: string[], apiKey: string, private random: () => number) {
    if (seeds.length === 0) {
      throw new Error('at least one seed endpoint is required');
    }
    this.seeds = seeds.slice();
    this.apiKey = apiKey;
  }

  async current(deadline: number): Promise<RouteDocument> {
    const previous = this.document;
    if (previous !== null && performance.now() < this.refreshAt) {
      return previous;
    }
    const candidates: string[] = [];
    if (previous !== null) {
      const other = previous.primary === 'east' ? 'west' : 'east';
      candidates.push(...previous.api[previous.primary], ...previous.api[other]);
    }
    for (const base of new Set([...candidates, ...this.seeds])) {
      const remaining = deadline - performance.now();
      if (remaining <= 0) break;
      const doc = await fetchDocument(base, this.apiKey, remaining);
      if (doc === null || (previous !== null && doc.epoch < previous.epoch)) continue;
      this.document = doc;
      this.refreshAt = performance.now() + doc.ttlMs;
      return doc;
    }
    if (previous === null) throw this.noRoute();
    this.refreshAt = performance.now() + previous.ttlMs / 2;
    return previous;
  }

  invalidate(): void {
    this.refreshAt = 0;
  }

  async primaryUrl(deadline: number): Promise<[string, string]> {
    const doc = await this.current(deadline);
    return [doc.primary, doc.api[doc.primary][0]];
  }

  async pickServing(model: string | null, exclude: Set<string>, deadline: number): Promise<[string, string]> {
    const doc = await this.current(deadline);
    const candidates: [string, number][] = [];
    for (const region of Object.keys(doc.api)) {
      if (exclude.has(region)) continue;
      if (model !== null && !model.includes('@')) {
        const entry = doc.aliases[model]?.[region];
        if (entry?.serving) candidates.push([region, entry.weight]);
      } else if (doc.healthy[region]) {
        candidates.push([region, 1]);
      }
    }
    if (candidates.length === 0) throw this.noRoute();
    const total = candidates.reduce((sum, item) => sum + item[1], 0);
    let point = this.random() * (total || candidates.length);
    for (const [region, weight] of candidates) {
      point -= total === 0 ? 1 : weight;
      if (point < 0) return [region, doc.api[region][0]];
    }
    throw this.noRoute();
  }

  noRoute(): TwinlakeError {
    return localError('NO_ROUTE', null, 'no route document could be obtained');
  }
}
