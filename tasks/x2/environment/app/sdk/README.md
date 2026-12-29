<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# SDKs (skeletons)

`task/interfaces/sdk.md` defines the SDK behavior and the testee protocol the evaluator uses.
The three testees here implement only the frame protocol and answer every operation with
`not_implemented`:

- `python/sdk_testee.py`
- `typescript/src/testee.ts` (with `node-shim.d.ts`, since no `@types/node` is vendored)
- `go/cmd/sdk-testee/main.go`

`build.sh --target sdk` builds them into `.quarry-build/sdk/<language>/sdk-testee`. Replace the
dispatch with real SDKs built on `clients/`: identical retries, backoff, deadlines,
idempotency keys, sessions, 64-bit values, byte-offset citation text, error kinds and SSE
parsing in all three languages.
