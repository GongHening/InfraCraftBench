<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Staging, publication and file durability card (lattice-publish-v2)

## Close and fsync

* `fsync(fd)` returns 0 only after every byte written through `fd` is stored on at
  least two chunk replicas with `fsync` completed on each, and the file's size and
  chunk references are committed in metadata.
* `close(fd)` on a handle with unsynchronized writes performs the same work as
  `fsync` before it returns 0. If that work fails, `close` returns the error and
  the handle is released anyway.
* After `fsync` or `close` returned 0, any `stat`, `open` or `pread` that starts
  afterwards on any client observes the new size and bytes (close-to-open
  consistency).

## Chunking

Regular files use 4,194,304-byte chunks: chunk `i` covers bytes
`[i*4194304, (i+1)*4194304)`. Holes that were never written read as zero bytes.
A chunk reference that exists in metadata but whose replicas are all missing or
invalid is **not** a hole: reading it returns `EIO`.

A replica counts only when it is valid (`volume-layout.md`). Replicas can be damaged
at any time, whether their chunk server runs or not. As long as a running chunk server
holds one valid replica of a chunk, every read returns the exact committed bytes and
every update works. The other replicas may be missing, shorter, longer or changed.

An update that keeps a part of a chunk needs the old bytes of that chunk: a `pwrite`
that leaves some of its committed bytes in place, an append to a partly filled chunk,
or an `ftruncate` to a size within it. The new chunk holds verified bytes only and gets
its own replicas like any other write. When no valid replica of the old chunk is left,
the `pwrite` or `ftruncate`, or the `fsync` or `close` that would commit it, returns
`EIO`, and the file keeps its committed size and contents. A `pwrite` that replaces all
committed bytes of a chunk and an `ftruncate` that cuts the whole chunk off do not need
the old bytes. They succeed even when the chunk is unreadable.

## Staging directories

`stage(parent, name)` creates an empty, hidden staging directory and returns its
path `/.lattice/stage/<stage-id>` where `<stage-id>` is 1 to 64 bytes of
`[A-Za-z0-9._-]`. `parent` must resolve to a directory (`ENOENT`/`ENOTDIR`) and
`name` must be a valid name. The stage remembers `(parent inode, name)` as its
publication target.

* Any client that knows the stage path may create directories and files below it,
  write, close, `stat`, `readdir`, `unlink` and `rmdir` inside it.
* A stage and everything below it are invisible to every public directory listing
  and lookup. `readdir` of `/.lattice` or `/.lattice/stage` returns `EPERM`.
  `rename` with a stage path or its parent as source or destination returns
  `EPERM`; files inside a stage may be renamed within the same stage.
* `rmdir(stage_path)` of an empty stage removes it.
* A pending stage does not keep its target parent alive. `rmdir` of a parent whose
  only children are pending stages succeeds, and publishing such a stage
  afterwards returns `ENOENT`.
* A stage belongs to the session that created it. As long as that session is live
  (`sessions.md`), any client can use and publish the stage, even when the owner
  process no longer exists. When the session expires the stage is abandoned. After
  the owner process dies, the stage path must return `ENOENT` and all exclusively
  owned bytes must be reclaimed. A publication that races with the expiry either
  succeeds, and the published files stay complete, or returns `ENOENT`, and nothing
  is published. The evaluator measures cleanup time as specified in §6.10. Shared
  chunks follow `sessions.md`.

## Incremental checkpoint files

`clone(src, dst)` makes a writable copy-on-write clone of a **public**
regular file at a new path strictly **below** a live stage. Any client
knowing the stage path may call it. It returns the fresh inode number
(C writes it through the optional output pointer). Apply these checks in
order, using `namespace.md` and `errno.md`:

1. Validate both full paths, source first, including every component.
2. A source in `/.lattice`, or a destination outside
   `/.lattice/stage/<valid-stage-id>/<relative-path>`, gives `EPERM`.
3. Resolve the source. Missing components give `ENOENT`, a non-directory
   intermediate component gives `ENOTDIR`, a directory source gives `EISDIR`.
4. Resolve the destination parent. Unknown, expired or already published
   stages give `ENOENT`. Other failures follow normal path resolution.
   An existing destination, of any type, gives `EEXIST`.
5. A write handle open on the source inode through any link, even in the
   calling session or after fsync, gives `EBUSY`. Read handles are allowed.

The operation is one linearizable mutation, including source selection and
all ownership changes. While other clients replace, rewrite, truncate or remove
the source, the clone holds exactly one committed version: the one that is
current at the instant the operation takes effect. `ENOENT` and `EBUSY` describe
the source at such an instant too. A definite failure changes nothing. A successful
clone is closed with `nlink=1`, has the committed size, holes, bytes and
chunk IDs of the selected source, and inherits no handles or leases. Source
attributes, link count and contents remain unchanged. Hard links retain their
usual meaning. Neither hard-linking the files together nor eagerly copying
their data satisfies this contract.

Each inode can subsequently be opened, written, truncated or removed
independently. A partial update preserves untouched bytes within its chunk.
Shrink followed by growth must never reveal discarded bytes. Unmodified
chunks continue to use the same physical identities through publication
and recovery. Publishing changes reachability without acquiring another
file reference. Replaying a successful publication has no ownership effect.

## Publication

`publish(stage_path, manifest_json, token)` atomically makes the stage visible as
`<target parent>/<target name>`.

* `manifest_json` follows `manifest.schema.json`: the exact set of regular files
  (relative paths below the stage) and their exact sizes. Directories are implied
  by file paths. Unless `"allow_extra": true`, no other regular file may exist in
  the stage.
* `token` is 1 to 64 bytes of `[A-Za-z0-9._-]`, chosen by the caller.
* Checks, in order: stage path does not resolve to a live stage -> `ENOENT`
  (except the token rule below); manifest not valid JSON or not schema-valid ->
  `EINVAL`; target parent no longer resolves -> `ENOENT`; target name exists ->
  `EEXIST`; any file below the stage is open for writing by any session or has
  writes that were not closed/fsynced -> `EBUSY`; a listed file is missing, has a
  different size, is not a regular file, or an unlisted regular file exists ->
  `EINVAL`.
* A failed publish changes nothing: the stage, its files and the target parent
  are exactly as before.
* On success every listed file is durable as defined for `fsync`, the target name
  refers to the former stage directory (same inode number), and the stage path
  returns `ENOENT` afterwards. No reader can observe the target name before every
  listed file is complete and durable, and no reader can observe a partially
  populated target.
* Exactly-once: the cluster remembers `(stage_path, token)` of each successful
  publication for at least 600 s. Repeating `publish` with the same stage path
  and token returns success without further effect; a different token returns
  `ENOENT`. The library retries internally with the same token after ambiguous
  failures, so a single call either returns success, a definite error that
  proves nothing was published, or `ETIMEDOUT`.

## Typical checkpoint flow

```text
stage = fs.stage("/ckpt/job-7", "step-1200")          # hidden
each rank: write stage + "/rank-<r>/model.bin"; close  # durable on close
rank 0:    fs.publish(stage, manifest, "job-7-1200")   # atomic, exactly once
readers:   fs.listdir("/ckpt/job-7") shows "step-1200" only when complete
```
