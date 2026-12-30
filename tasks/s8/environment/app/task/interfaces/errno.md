<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Error card (lattice-errno-v2)

Every C ABI function returns `0` (or a non-negative count/handle) on success and
`-errno` on failure, using the Linux x86-64 errno numbers below. The C ABI never
reports a failure only through the thread-local `errno`; callers must use the
return value. The Python SDK raises `OSError(errno_value, strerror, filename)`;
CPython then selects the subclass (for example `FileNotFoundError` for `ENOENT`
and plain `OSError` for `ENOTEMPTY`). The raised exception's `errno` attribute
equals the C ABI value for the same call, and its class is exactly the class
CPython constructs for that errno.

| Name | Number | Meaning in Lattice FS | Definite? |
| --- | ---: | --- | --- |
| `EPERM` | 1 | link to a directory; forbidden reserved-tree operation or invalid clone direction | yes |
| `ENOENT` | 2 | missing path component, missing entry, unknown or expired stage | yes |
| `EIO` | 5 | data unreadable (no live valid replica) or a definite internal failure; a mutation that returns `EIO` has not taken effect | yes |
| `EBADF` | 9 | unknown handle, or handle mode does not allow the call | yes |
| `EBUSY` | 16 | write lease held by another live session; clone from a write-open inode; publish with a staged file still open for writing; removing/renaming `/` | yes |
| `EEXIST` | 17 | target exists (`mkdir`, exclusive `create`, `link`, `clone`, publish destination) | yes |
| `ENOTDIR` | 20 | path component or required directory is not a directory | yes |
| `EISDIR` | 21 | directory where a file is required | yes |
| `EINVAL` | 22 | invalid argument or name, directory moved below itself, invalid or mismatching publish manifest | yes |
| `ENOSPC` | 28 | no chunk placement has space | yes |
| `ENAMETOOLONG` | 36 | component longer than 255 bytes | yes |
| `ENOSYS` | 38 | testee only: operation not provided by this driver | yes |
| `ENOTEMPTY` | 39 | `rmdir` or directory replacement of a non-empty directory | yes |
| `ETIMEDOUT` | 110 | the total operation deadline expired before the outcome was known | **no** |
| `ESTALE` | 116 | handle belongs to an expired session or a reclaimed file | yes |

## Deadlines, retries and ambiguity

* Every C ABI and SDK call has one **total** deadline that starts before the first
  attempt. The default is 10,000 ms and is configured by `deadline_ms` in the
  connection spec. Per-attempt timeouts, internal shard/coordinator retries,
  leader discovery and backoff all consume the same budget.
* The library retries internally after transient conditions (leader change,
  coordinator crash, connection loss, a metadata process that accepted the request
  and does not answer). While another metadata process can serve the call, it
  completes there before the deadline. A retried mutation carries the same
  operation identity, so it takes effect at most once, and the reply reports the
  outcome of the attempt that took effect. A mutation that took effect is never
  reported with a definite error (for example `EEXIST` or `ENOENT` caused by its
  own earlier attempt). This also holds when a process executes an attempt long
  after another attempt has completed.
* `ETIMEDOUT` is returned only after the total deadline expired without a known
  outcome. It must not be returned before 90% of the deadline has elapsed and
  the call must return no later than the deadline plus 1,500 ms.
* Transient internal conditions are never surfaced as `EAGAIN`; they are retried
  until the deadline.
