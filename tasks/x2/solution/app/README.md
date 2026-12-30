<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# X2: Quarry, multi-tenant RAG with verifiable freshness and deletion

Quarry is a retrieval-augmented answering platform for several tenants. `task/spec.md` and
`task/interfaces/` specify it. `platform/README.md` describes how the services divide the work and what
happens when one of them, a device or the object store fails. `STATUS.yaml` has a claim per requirement.

| Path | What it is |
| --- | --- |
| `platform/` | the services, their image and the implementation of `deploy.sh` |
| `sdk/` | SDKs in Python, TypeScript and Go |
| `clients/` | raw HTTP clients, one request per call |
| `hng/`, `vendor/simaccel/` | embedding library, SimAccel client and simtok tokenizer |
| `deploy/` | default configuration, inventory and endpoints examples |
| `tests/`, `tools/public_probe.py`, `selftest.sh` | library and platform tests |
| `task/` | the contract: specification, interfaces, schemas, workload and fault plans |

```
./build.sh                       # SDKs, libraries and both image versions, offline
./build.sh --target context      # the build context of single-host grading, without a docker CLI
python3 -m unittest discover -s tests -p 'test_*.py'
./deploy.sh up --inventory inventory.json --out endpoints.json
./selftest.sh --endpoints endpoints.json --credentials creds.json --out out/
```

The build needs a C compiler, make, Python 3.11+, Node.js 22+ with `tsc`, and Go 1.22+
(`toolchains.lock.json`). The compiled-library test needs `./build.sh --target sdk` first.
