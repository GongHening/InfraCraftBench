// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// Contract tests of the supplied wire helpers; compiled by build.sh and run by selftest.sh with node.
import {fromResponse} from './errors';
import {parseRouteDocument, parseU64, sha256Hex} from './wire';

let failures = 0;

function check(name: string, condition: boolean): void {
  if (!condition) {
    failures += 1;
    process.stderr.write('FAIL ' + name + '\n');
  } else {
    process.stderr.write('ok   ' + name + '\n');
  }
}

function throws(fn: () => unknown): boolean {
  try {
    fn();
    return false;
  } catch {
    return true;
  }
}

check('u64 max exact', parseU64('18446744073709551615') === 18446744073709551615n);
check('u64 above 2^53 distinct', parseU64('9007199254740993') !== parseU64('9007199254740992'));
check('u64 rejects leading zero', throws(() => parseU64('01')));
check('u64 rejects overflow', throws(() => parseU64('18446744073709551616')));
check('sha256 of empty', sha256Hex(new Uint8Array(0)) ===
      'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');

const doc = parseRouteDocument({
  format: 'twl-routes-v1', epoch: '9007199254740993', primary: 'east', issued_by: 'west', ttl_ms: 800,
  regions: {east: {api: ['http://127.0.0.1:1'], healthy: true, accepting_writes: true},
            west: {api: ['http://127.0.0.1:2'], healthy: true, accepting_writes: false}},
  aliases: {'prod-small': {east: {ref: 'chat-small@1', weight: 70, serving: true},
                           west: {ref: 'chat-small@1', weight: 30, serving: false}}},
});
check('route epoch exact', doc.epoch === 9007199254740993n);
check('route alias weight', doc.aliases['prod-small']['east'].weight === 70);
check('route ttl range', throws(() => parseRouteDocument({format: 'twl-routes-v1', epoch: '1', primary: 'east',
                                                              issued_by: 'east', ttl_ms: 100, regions: {}, aliases: {}})));

const body = new TextEncoder().encode(JSON.stringify({error: {code: 'REGION_NOT_PRIMARY', message: 'x', definite: true,
  retryable: true, region: 'east', epoch: '18446744073709551614', primary: 'west'}}));
const error = fromResponse(421, {'x-geo-region': 'east'}, body, 'east');
check('421 classification', error.info.code === 'REGION_NOT_PRIMARY' && error.info.definite && error.info.retryable);
check('421 epoch exact', error.info.epoch === '18446744073709551614');
const bad = fromResponse(503, {}, new TextEncoder().encode('not json'), 'west');
check('malformed body', bad.info.code === 'UNEXPECTED_RESPONSE' && bad.info.http_status === 503);

process.exit(failures === 0 ? 0 : 1);
