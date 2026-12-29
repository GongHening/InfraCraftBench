<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Native SDK and sdk-testee v1

Provide reusable client libraries and executable adapters in exactly three
languages: Go, Python and TypeScript.
The supplied Python direct transport and Go/TypeScript frame codecs are building
blocks, not completed SDKs. All REQUIRED cases apply independently to each SDK.

`--endpoints FILE` accepts the deployment endpoints shape. connect may override
it with `config.endpoints` (same services object) for deterministic fake servers.
Stdin/stdout frames: 4-byte unsigned big-endian byte length, then UTF-8 JSON,
max 2097152 bytes; stdout contains no logs. Use stderr for logs. No newlines or
length-including-self variation. One command/reply at a time.

hello -> {"lang":"python","sdk_version":"1.0.0","optional_features":[]}.
connect with {"config":{"timeout_ms":5000,"max_retries":3}} -> {"result":"ok"}.
Defaults are 5000 ms and 3 retries. close -> {"result":"ok"}; bye replies then exits0.
op: {"cmd":"op","id":1,"op":"put","args":{"key":"base64","value":"base64",
"expected_version":"0","ttl_ms":"1000","client_id":"9007199254740993",
"seq":"1","route_epoch":"1"}}. Optional fields are omitted, never null.
GET/DELETE use key; DELETE may condition/session; PUT uses key/value and all
above options. SCAN args start,end,cursor are base64; limit is integer1..1000.
PING/STATS args={}. Unknown cmd/args/invalid base64/u64 returns runtime_error;
valid REQUIRED operations must never return runtime_error or skipped.

Every op reply echoes id and actual attempts (KVP data-op transmissions excluding
HELLO, route fetches and failed connect before sending a frame). OK form:
{"id":1,"result":"ok","attempts":1,"value":{"version":"1"}};
GET adds value(base64), SCAN returns entries[{key,version,value}] and cursor,
STATS uses live_keys/used_bytes/capacity_bytes/connections decimal strings;
PING value={}. Error: {"id":1,"result":"error","code":"NOT_FOUND",
"retryable":false,"attempts":1}. runtime_error includes detail. A transport
read timeout maps TIMEOUT; EOF after transmission maps UNAVAILABLE. Unknown
wire status or malformed response maps INTERNAL with retryable=false.

Automatic retry eligibility: definite OVERLOADED, NOT_LEADER, WRONG_SHARD; or
indefinite TIMEOUT/UNAVAILABLE for read-only ops or session PUT/DELETE only.
NO_SPACE, INTERNAL, SESSION_EXPIRED, VERSION_MISMATCH and all validation errors
are never automatically retried. Error.retryable describes eligibility for that
operation even after its retry/deadline budget is exhausted. No hidden conversion
of a non-session write into a session is permitted by sdk-testee; normal library
APIs may offer opt-in sessions. Retries preserve every original logical argument.

NOT_LEADER follows LeaderHint. WRONG_SHARD triggers GET /admin/v1/shards at a
control endpoint, updates the route cache without epoch regression, then follows
OwnerHint/current ownership. Cached RouteEpoch is attached if ROUTE is negotiated.
An SDK sends each operation along its cached route, or to a configured `kv`
endpoint if it has none, and does not fetch the shard table before the operation;
only WRONG_SHARD causes a refresh. A client that is connected across a split or
move therefore sends its next attempt to the old node first, and that attempt
counts in `attempts`.
At most 4 total attempts with default max_retries=3; after first WRONG_SHARD,
remaining route-refresh work has a 2000 ms deadline inside the operation budget.
OVERLOADED waits a seeded or nonnegative jittered backoff >=10 ms before retry.
No retry resets timeout. Default timeout is tested at 5000 ms +/-250 ms scheduler
allowance on otherwise idle SDK runner; override 150 ms at 150..400 ms. The
script server can withhold replies. Cross-language comparisons normalize values,
codes, retryability and attempts; they exclude elapsed times/server names.

Required scripted cases: exact uint64 (>2^53 and 2^64-1), non-UTF8 bytes, every
canonical error, session/non-session TIMEOUT and UNAVAILABLE, leader redirect,
WRONG_SHARD refresh and exhaustion, OVERLOADED backoff, default and overridden
whole-operation deadlines, all operations, preserved CAS/TTL/session arguments,
EOF and malformed response. Required deployment cases: read/write/scan through
native libraries and retry after actual split/migration. None are optional.
