<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Python loader library (bramble_loader)

Engines import the package from `<repository>/loader` (`PYTHONPATH`), using
CPython 3.11 or newer with only the standard library. The native helper
`lib/libbramble_native.so` is located through `BRAMBLE_NATIVE_LIB` or relative to
the package; the loader MAY fall back to pure Python, with identical results.

```python
from bramble_loader import Loader, LoaderError

loader = Loader("http://127.0.0.1:7201", lease_ttl_ms=30000, timeout_s=10.0)
release = loader.open("sim-70b", "v2", expected_root=None)
release = loader.open_active("sim-70b", expected_root=None)
release.root        # str, 64 lowercase hex
release.model       # str
release.version     # str
release.manifest    # dict, parsed v2 manifest
release.files       # dict[str, memoryview], read-only, one entry per listed file
release.lease_lost  # bool, True after a renewal was rejected
release.close()     # idempotent; releases mappings and deletes the lease
```

`Loader` is also a context manager per release (`with loader.open(...) as r:`).
`lease_ttl_ms` must be 5000..600000. `Loader.open(model, version)` without
keywords is the legacy call. It keeps working and verifies like every other call.

For aliases, `release.model` and `release.version` identify the requested
binding (the model's active binding for `open_active`). `release.manifest` is
the parsed first-seal manifest, whose labels may differ. Validate it against
the root without rewriting it or treating a label difference as corruption.

## Semantics

1. Resolve the release: `open` asks the daemon for the published release of
   `(model, version)`; `open_active` asks for the node's active release. When
   `expected_root` is given and the daemon's root differs, raise `ROOT_MISMATCH`.
2. Acquire a lease (`daemon-http.md`) before opening any file; renew it from a
   background thread at least every `lease_ttl_ms/3`. While the daemon cannot be
   reached the thread keeps trying, at least every 2 s, so that the lease is renewed
   as soon as the daemon is back. `lease_lost` becomes true only when the daemon
   answers that it does not know the lease.
3. Read `MANIFEST.json` from the published path; it must be valid for the root
   (`manifest.md`), else `CORRUPT`.
4. Map every listed file read-only, check its size, and hash every chunk (the
   whole file, not a sample). Any mismatch is `CORRUPT`. Only then return.
5. On any error, unmap what was mapped, delete the lease, and raise; never return a
   partially verified release. A file larger than 2^31 bytes is ordinary.

The loader uses only the daemon's local API of `daemon-http.md` and the published
directory that the API names. It needs no other access to the daemon or the network.

`LoaderError(code, message, retryable)` codes:

| code | meaning | retryable |
| --- | --- | --- |
| `NOT_FOUND` | the daemon does not know the model/version (or no active release) | no |
| `NOT_READY` | known but not published on this node | yes |
| `ROOT_MISMATCH` | daemon root differs from `expected_root` | no |
| `CORRUPT` | manifest or bytes fail verification | no |
| `DAEMON_UNAVAILABLE` | connection failure, timeout or daemon 5xx | yes |
| `INVALID_ARGUMENT` | bad name, root or TTL | no |

The legacy loader raises `BrambleError`; `LoaderError` may subclass it.
