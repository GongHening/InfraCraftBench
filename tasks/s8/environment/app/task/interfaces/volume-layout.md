<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Chunk volume layout card (lattice-volume-v1, evidence-visible)

The evaluator reads chunk volumes directly, outside every SUT process and
namespace, to account physical capacity and to verify replica durability. It also
changes, cuts, extends and removes replica files in place, while the chunk servers run
or are stopped, to check `fsck` and reads. This layout is therefore a frozen contract,
unlike the internal RPC protocols, which you may change.

* Each chunk server owns exactly one volume directory `V` (inventory `volume`).
  It stores nothing outside `V` except logs. Every regular file anywhere below
  `V` counts as physical usage with its `st_size`.
* A **replica** of chunk `<id>` is the regular file `V/chunks/<hh>/<id>` where
  `<id>` is 32 lower-case hex digits and `<hh>` its first two digits. Its content
  is exactly the chunk's logical bytes, starting at file offset 0: no header,
  padding, compression or encryption. A sealed replica's length is the chunk's
  length (4,194,304 bytes except the final chunk of a file, or a shorter written
  extent). Other files (sidecars, journals, trash, temporary files) may exist
  anywhere else, including `V/chunks/<hh>/<id>.<suffix>`, and only count as
  physical bytes.
* A file that matches the replica name pattern is treated as a replica of `<id>`
  by `fsck` even if no sidecar or in-memory index knows about it; a chunk server
  restarted on a volume rebuilds its inventory from these files.
* A replica is **valid** when its length and bytes equal the chunk content
  committed in metadata. The evaluator decides validity independently from the
  content generator tags in `testee.md`: the first 20 bytes of a chunk name the
  file token and chunk index, so a final chunk of 20 to 31 bytes is still
  attributed; shorter chunks only count as physical bytes. After a truncation the
  committed chunk is the shorter prefix, so its replica files must have that length.

## Capacity accounting (contract for metrics and statfs)

* `physical(V)` is the sum of `st_size` of all regular files below `V`.
* `lattice_chunk_volume_bytes{node}` and `statfs.physical_used_bytes` are defined
  through `physical` (`observability.md`).
* After a quiescent period the evaluator requires
  `sum(physical) <= 3.03 * L + 32 MiB` where `L` is the sum of sizes of every live
  regular file plus every retained open-unlinked file (`task/spec.md`, GC-002).

## Incremental checkpoint reconciliation

The workload of REQ-S8-CLONE-002 in `spec.md` §6.13 uses full, distinct 4 MiB
chunks. The workload of REQ-S8-CLONE-003 also uses shorter final chunks and is
sampled once only its surviving versions are left. Patches preserve the first 32
bytes of a chunk. The evaluator computes
SHA-256 over each expected **whole** version, including the patch, and over
every raw replica. At each stable sample there is exactly one chunk ID per
expected digest, the same ID across observations. A changed digest requires
a fresh ID. The set of replica-pattern files must contain no other versions.
Each expected version has at least two valid replicas on distinct servers,
each backed by a different regular file. Live replicas must not disappear
between observations. Volume symlinks are prohibited.

For these samples also require `sum(physical) <= 3.03 * U + 32 MiB`, where
`U` counts each distinct expected chunk version once. Auxiliary files count
against physical space as usual. `statfs` must report the independently
scanned physical usage within 1%, and exact logical size and file count
including staged and retained inodes. Cloning therefore increases logical
usage while leaving shared data unchanged. GC-002 still uses its original
bound on workloads without cloning.
