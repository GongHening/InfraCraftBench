<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# SDKs

One client per language behind the testee protocol of `task/interfaces/sdk.md`:

- `python/sdk_testee.py`, on top of `clients/python/quarry_client.py`
- `typescript/src/testee.ts`, on `fetch` (with `node-shim.d.ts`, since no `@types/node` is vendored)
- `go/cmd/sdk-testee/client.go`, on `net/http`, and `main.go` with the protocol

`build.sh --target sdk` builds them into `.quarry-build/sdk/<language>/sdk-testee`. The three behave
identically: the deadline covers a whole operation with its retries and waits, every attempt sends
the same headers and bytes, and 64-bit values stay decimal strings.
