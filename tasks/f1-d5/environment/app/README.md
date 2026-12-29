<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# F1-D5 participant starter

Start with [task/spec.md](task/spec.md). Python 3.11+, Go 1.22+, Node 20+ and
TypeScript 5+ are the baseline toolchains; pin changed dependencies locally.
The provided Python KVP codec, Go binary codec, TypeScript binary codec, framed
SDK testee I/O, node-agent deployment client and sample workload generator are
working support utilities. The server and SDK operation handlers deliberately
raise/exit until implemented; they are not a reference solution.

`./deploy.sh build` compiles/packages artifacts offline. Then
`./deploy.sh up --inventory inventory.json --out endpoints.json` uses real node
agents described by task/interfaces/deploy.md. No topology is silently replaced
with loopback processes. `./selftest.sh --endpoints endpoints.json --out results`
performs public black-box checks and writes JUnit. See SCORING.md for how a
submission is scored. No external services or package downloads are needed by support code.
