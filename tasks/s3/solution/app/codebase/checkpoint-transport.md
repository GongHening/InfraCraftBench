<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper checkpoint transport v2

The I/O node serves HTTP/1.1 on the topology's `io_address`. Rank, step and attempt travel in
the URL, so no reply depends on the byte length of a request.

| Request | Sender | Meaning |
| --- | --- | --- |
| `POST /v2/JOB/switch` | controller | `{"attempt_id":ID,"spec":SPEC}` hands the job to a new cohort and returns `resume_step` and the `rejected` generations. After `end`, `{"attempt_id":null}` settles a job without a successor. |
| `POST /v2/JOB/end` | controller | Revokes the write authority of the last cohort. |
| `GET /v2/JOB/catalog` | controller | Steps of the valid committed generations. |
| `POST /v2/JOB/ATTEMPT/STEP/RANK/declare` | each rank | Exact length of each of the rank's four files. |
| `PUT /v2/JOB/ATTEMPT/STEP/RANK/FILE` | each rank | Content of one declared file. |
| `POST /v2/JOB/ATTEMPT/STEP/publish` | rank zero | Authorizes the manifest. |
| `GET /v2/JOB/ATTEMPT/STEP/progress` | other ranks | Waits for the commit. |
| `POST /v2/JOB/ATTEMPT/final` | rank zero | Publishes the terminal model as the final model. |

HTTP 409 means that the attempt lost its authority and must stop. Other errors are temporary, and
the job's policy decides whether the rank sends the same captured bytes again or the job fails.

## Writing a generation

A rank copies its mutable state before `checkpoint` returns. The immutable padding is borrowed
until its PUT returns. A single writer thread per rank sends the files, with the padding on a second
connection, so at most one generation is in flight and one snapshot is held in memory.

The I/O node reserves the space of a generation once all four ranks have declared it. If the quota
has no room, the declaration waits. Declare, publish and progress requests wait up to two seconds for
their journal transition and then return an incomplete reply, which the client answers with the same
request. A repeated declaration returns the files that are already durable, so a retry resumes the
same snapshot. A repeated PUT must carry the same bytes and changes nothing.

Each shard streams to a staging directory and to BlobStore in 64 KiB blocks. Its record enters the
journal after BlobStore has confirmed it and the local file and its directory are synced. For the
commit, the node syncs the local manifest, checks with the worker agents that all four ranks are
alive, mirrors the manifest, renames the staging directory and records the commit.

## Reservations, retention and readers

The journal of a job counts the committed generations and those being erased against the quota.
Reservations also count the files already under `/data/transactions` and the larger of twice their
size and 1 MiB for metadata updates. The background janitor erases a generation if
`keep_last` newer valid ones exist, if the
generation in flight does not fit, or if it is damaged beyond repair and the job has ended. It never
erases the newest valid one. A removal is recorded before the first file goes, leaves the catalog at
that moment and is finished by the next service if this one dies. No checkpoint request waits for an
erasure, except a declaration that needs its space.

After the four ranks exit successfully, the controller fences the job and verifies the last
`keep_last` scheduled checkpoints in the catalog, including the terminal one. A short job needs
only the checkpoints it scheduled. If the quota could not retain that history, the controller
reports FAILED with the event `retention_failed`. Readers may still hold older generations.

A reader holds a shared flock on the generation directory. The janitor needs the exclusive lock and
never waits for it. It looks again after 0.25 seconds, because a reader closes without notice.

## Changing the cohort

The I/O node first takes a new write epoch at BlobStore, then records it and drains the requests of
the old cohort. A PUT that outlives the I/O process keeps its original epoch and gets HTTP 409. The
controller repeats a switch with the same attempt ID, which returns the same epoch. If a job ends,
`end` takes an epoch under a new ID before the terminal state is reported, and the last removals use it.

The node then settles the generation in flight. Without its remote manifest it is incomplete and is
erased. With it, the generation is adopted from the inventory that the journal recorded. Before the
node returns a resume step, it reads both copies of all 17 files of that generation, because a HEAD
request only repeats the digest of the upload. It rebuilds a damaged or missing copy from the other
tier and leaves intact copies alone. A generation is rejected if one of its files has no intact copy,
and the next older one is checked.

The catalog applies the same rule. It compares inode, size and modification time of the local files
with the values recorded at the commit and reads only files that changed.
