<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Namespace semantics card (lattice-namespace-v2)

This card is normative for every client-visible namespace operation, whether it is
called through the C ABI (`lattice.h`), the Python SDK, or a testee driver. It
defines a POSIX subset. Anything not listed here is out of scope.

## Paths and names

* Paths are absolute, UTF-8 byte strings beginning with `/`. Components are
  separated by a single `/`; a trailing `/` is not allowed except for the root
  path `/` itself. Paths are compared byte-for-byte; no Unicode normalization
  or case folding is performed.
* A component name is 1 to 255 bytes, contains no `/` and no NUL byte, and is
  neither `.` nor `..`. A longer name yields `ENAMETOOLONG`; any other invalid
  name or path syntax yields `EINVAL`.
* `/.lattice` is a reserved internal directory (see `publish.md`). It never
  appears in `readdir("/")`. Creating, renaming, linking or removing
  `/.lattice` or `/.lattice/stage` yields `EPERM`; `readdir` of either yields
  `EPERM`.
* Inode numbers are unsigned 64-bit integers, unique for the lifetime of a
  cluster and never reused. The root directory has inode number 1.

## Inode link counts

* A regular file's `nlink` equals the number of directory entries that name it.
  It is 0 only for an unlinked file that is still open (`fstat`).
* A directory's `nlink` equals 2 plus the number of its subdirectories. Staging
  directories (see `publish.md`) are not counted by any public directory.
* A pending stage is not an entry of its target parent. It does not make that
  directory non-empty for `rmdir` or for a directory replacement.

## Operations and error precedence

Path resolution walks every component of the parent path: a missing component
yields `ENOENT`; a component that exists but is not a directory yields
`ENOTDIR`. For every operation the checks below are evaluated **in the listed
order** and the first failing check determines the error. All operations are
atomic: they either take full effect or none.

| Operation | Ordered checks and results |
| --- | --- |
| `mkdir(p)` | name of p valid; resolve parent(p); p exists -> `EEXIST`; success returns the new inode number |
| `create(p)` (exclusive) | name of p valid; resolve parent(p); p exists (any type) -> `EEXIST`; success returns the new inode number |
| `unlink(p)` | name valid; resolve parent(p); p missing -> `ENOENT`; p is a directory -> `EISDIR`; remove entry |
| `rmdir(p)` | name valid; resolve parent(p); p missing -> `ENOENT`; p not a directory -> `ENOTDIR`; p has entries -> `ENOTEMPTY`; remove |
| `link(s, d)` | names valid (s then d); resolve parent(s); s missing -> `ENOENT`; s is a directory -> `EPERM`; resolve parent(d); d exists -> `EEXIST`; add entry |
| `clone(s, d)` | use the ordered checks under Incremental checkpoint files in `publish.md`. Creates a staged regular file with a new inode and independent link count |
| `rename(s, d)` | names valid (s then d); resolve parent(s); s missing -> `ENOENT`; resolve parent(d); d names the same inode as s -> success, no change; s is a directory and d equals s or lies below s -> `EINVAL`; d exists: s file and d directory -> `EISDIR`, s directory and d file -> `ENOTDIR`, both directories and d non-empty -> `ENOTEMPTY`; replace |
| `stat(p)` | resolve parent(p); p missing -> `ENOENT`; returns `ino`, type, `nlink`, `size`, `mtime_ns`, `ctime_ns` |
| `readdir(p)` | resolve parent(p) then p itself; p missing -> `ENOENT`; p not a directory -> `ENOTDIR`; returns every entry except `.`/`..` |

`stat("/")` and `readdir("/")` resolve without a parent. The root cannot be
removed or renamed (`EBUSY`).

## Rename details

* A rename that replaces an existing file decrements the replaced file's `nlink`.
  If that reaches 0 the replaced file is unlinked under the open-unlink rules in
  `sessions.md`.
* Replacing an empty directory removes it.
* A directory rename changes the moved directory's parent; the old parent loses
  one link and the new parent gains one, unless they are the same directory.
* The source and destination parents may be stored on different metadata shards,
  and the moved or replaced inodes may be on further shards. The semantics are
  identical in every placement. Moving a directory below itself is rejected
  even when the ancestors involved live on different shards and even when
  another client concurrently renames one of those ancestors. No sequence of
  successful renames may ever create a directory cycle or make a directory
  unreachable from `/`.

## Consistency

Namespace operations are linearizable (equivalently, each is a strictly
serializable transaction over the whole namespace):

1. Every operation appears to take effect at one instant between its invocation
   and its response.
2. Any operation that starts after another operation returned, on any client,
   observes that operation's effect. Client-side caches must not violate this.
3. A reader never observes a state in which a renamed entry is present at both
   its source and its destination, or at neither, or any other intermediate
   state of a multi-shard operation.
4. An operation that returned success has taken effect and survives every crash
   or failover described in `task/spec.md`. An operation that returned a
   definite error (every errno except `ETIMEDOUT`) has not taken effect.
   `ETIMEDOUT` means the outcome is unknown; see `errno.md`.
5. A metadata process that stops for any time and then continues does not break
   these rules. Nothing it still holds takes effect a second time or undoes a later
   operation, and every reply it sends reflects all operations that completed
   through other metadata processes before the request was made.

Directory listings are part of this guarantee: a `readdir` returns the exact
entry set of one linearization point, including when the listing needs more
than one internal page. This holds for directories with several thousand entries
that other clients change during the call. A listing also completes within the
operation deadline when such changes never stop.
