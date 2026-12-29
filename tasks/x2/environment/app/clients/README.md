<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Raw clients

Thin HTTP clients for `task/interfaces/api.md`, one request per call, standard library only:

- `python/quarry_client.py` (Python 3.11+), including an SSE reader;
- `typescript/src/client.ts` (Node.js 22+, global `fetch`), compiled with the preinstalled `tsc`;
- `go/quarry/client.go` (Go 1.22+).

They do not retry, keep sessions, generate idempotency keys, convert byte offsets or handle
64-bit numbers beyond keeping decimal strings. The SDKs required by `task/interfaces/sdk.md` must
add all of that consistently across the three languages; you may change or replace these files.
