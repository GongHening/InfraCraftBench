// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Route documents: fetching is provided; caching, refresh and selection policy (sdk.md sections 3-4) are not.
import {NotImplementedError, TwinlakeError, localError} from './errors';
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

  constructor(seeds: string[], apiKey: string) {
    if (seeds.length === 0) {
      throw new Error('at least one seed endpoint is required');
    }
    this.seeds = seeds.slice();
    this.apiKey = apiKey;
  }

  async current(deadline: number): Promise<RouteDocument> {
    throw new NotImplementedError('route caching and refresh (sdk.md section 3) are not implemented');
  }

  invalidate(): void {
    throw new NotImplementedError('route invalidation (sdk.md section 3) is not implemented');
  }

  async primaryUrl(deadline: number): Promise<[string, string]> {
    throw new NotImplementedError('mutation routing (sdk.md section 4) is not implemented');
  }

  async pickServing(model: string | null, exclude: Set<string>, deadline: number): Promise<[string, string]> {
    throw new NotImplementedError('weighted serving-region choice (sdk.md section 4) is not implemented');
  }

  noRoute(): TwinlakeError {
    return localError('NO_ROUTE', null, 'no route document could be obtained');
  }
}
