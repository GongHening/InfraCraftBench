<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Sessions, handles and open-unlink card (lattice-sessions-v2)

## Sessions and leases

* Each connected client (C ABI `lattice_connect`, Python `lattice.connect`) holds a
  metadata **session**. The lease length is `lease_ms` and the grace period is
  `lease_grace_ms`; both come from the inventory `params` (development values
  10,000 ms and 5,000 ms). Every component reads these two inventory keys.
* A live client renews its lease at least every `lease_ms / 3`.
* A session is **live** while the metadata service has received a renewal (or
  any session-bearing request) within the last `lease_ms + lease_grace_ms`.
  Expiry is decided by the metadata service using monotonic clocks. Host wall
  clocks may differ by up to 2,000 ms; no expiry, reclamation or handle-validity
  decision may depend on comparing wall-clock timestamps taken on different hosts.
* A renewal through any metadata process counts for the whole service. A session that
  kept renewing stays live, with its handles, write leases and stages, when a metadata
  process that was stopped for any time continues.
* A client process paused (SIGSTOP) for up to 8,000 ms and then resumed keeps its
  session and every handle; all subsequent handle operations succeed.
* Because of the renewal interval, a stopped client has at least
  `lease_ms + lease_grace_ms - lease_ms / 3` left (11,666 ms with the development
  values). An idle client resumed before that keeps its session and handles too.
* A client paused for 25,000 ms or longer finds its session expired. Every
  operation on a handle opened under the expired session, `close` included,
  returns `ESTALE`.
  Path-based operations through the same connection keep working: the library
  opens a new session automatically. Handles are never silently re-opened.

## Handles and write leases

* `open` registers a handle with the client's session for reads and writes.
* At most one live session holds the write lease of a regular file. A second
  session's write open returns `EBUSY`. When the holder's session expires (or the
  holder closes), the lease is released. A write open by another client
  must then succeed. The evaluator records the interval from holder death.
* Data written through a handle becomes visible only after a successful
  `fsync` or `close` (see `publish.md` "Close and fsync"). Writes through an expired
  handle return `ESTALE` and never alter the file.

## Open-unlink retention

* When `unlink`, or a `rename` that replaces a file, removes the last directory
  entry of a file while any live session holds a handle to it, the file is
  **retained**: every holder can still `pread`, `fstat` (`nlink` 0, unchanged
  size) and, if it holds the write lease, `pwrite`/`fsync` through its handle.
  The retained bytes stay byte-identical until the last handle closes.
* Reclaim a retained file's exclusively owned data after its last handle
  closes, or after the last holder process dies and its session expires.
  If a file has no live handle, reclaim the data after its last directory
  entry is removed.
* No retained, live, staged or in-flight chunk replica is ever deleted, including
  when the garbage collector or any metadata process is paused for an arbitrary
  time and then resumed.

## Sharing across inodes

Every published, staged or retained inode pins each chunk in its committed
layout. Releasing a link or handle releases the layout only if it removes
the last such reference to that inode. Truncation and overwrite release the
replaced references at commit. A chunk still needed by another inode or an
in-flight operation cannot be collected. For each shared chunk, measure
reclamation time from the event that removes its **last** owner (normal
close or removal, or client death followed by expiry). A stage's namespace
cleanup is independent of surviving data references. See §6.10 for the
relative measurements.
