<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# S3 measurements · matched-step-baseline-v1

The native evaluator checks correctness and reports measurements for each run.
The supervisor grades the bundled solution on functional results alone. It
compares each submission with the bundled solution on the same host and profile.
Use the same three seeds in both runs. Each lower-is-better value must satisfy
`submission * 0.95 <= solution`. Each higher-is-better value must satisfy
`submission >= 0.95 * solution`. Missing values are never substituted with zeros.

| Metric | Median across SUT cases | Direction | Floor |
| --- | --- | --- | --- |
| `pause_median_ns` | Median pause of each clean seed | lower | 150 ms |
| `clean_ettr` | Clean ETTR | higher | none |
| `mixed_ettr` | Mixed-fault ETTR | higher | none |
| `drain_median_ns` | Terminal drain of each completed job | lower | none |
| `worker_recovery_median_ns` | Each worker kill to the start of a completed step in a new cohort | lower | none |
| `cancel_median_ns` | Cancel trigger to observed CANCELLED in the `cancel` cases | lower | 1 s |
| `io_failure_median_ns` | First rejected ENOSPC write to observed FAILED in the `io_fail` cases | lower | 1 s |
| `stop_median_ns` | Each host invocation of deploy.sh stop, including Docker exec | lower | 1 s |
| `ack_replacement_median_ns` | Pre-install receipt cut to release after verified replacement | lower | none |

All times are in nanoseconds on the evaluator's monotonic clock. ETTR is a
dimensionless fraction. A submission cannot provide its own timestamps. A median
below its floor counts as the floor, for the submission and for the bundled
solution, because the driver cannot tell such short times apart.
The internal baseline and synchronous control are distinct from the separately
graded bundled solution.

A completed global step requires all four ranks in one attempt.
E_s is their latest step_end.
d_s=E_s-E_(s-1) within an attempt. For its first completed step use the earliest
rank step_begin as origin. Interrupted partial-rank steps are not useful work.

Each clean candidate has a separate matched no-checkpoint run of the same
immutable padded GPT script, seed, 600 steps, evaluation schedule, W=4, runtime,
CPU pinning, memory budget and storage environment. Evaluator baseline_idtrain.py
performs no persistence and is never imported in candidate runs. Workload-owned
checkpoint-ready state hashing is left in both runs to keep common audit cost
paired. The three seeds run at the same time on disjoint CPU sets. Each seed
starts with a discarded 20-step no-checkpoint run, then runs its full pair
consecutively in fresh containers. The no-checkpoint run goes first for the
second seed and second for the other two. Every baseline trajectory is also
checked against independent replay.

For each successfully persisted nonterminal checkpoint at completed step c,
the durable commit time C is when the driver opens the published files of both
tiers in response to the `manifest_durable` report. Take k as the first complete
same-attempt step after C, with k>=c+1.
Pause = max(0, sum(d_s-b_s for s=c+1..k)). Do not start at c and do not
stop at the last pre-commit step. A missing post-commit step is not a zero pause.
Require all eleven scheduled nonterminal clean checkpoints. Every seed must supply
all eleven windows, and its value is their median. In at least eight of the eleven
the latest rank step_begin of step c+1 must precede C.
Keep slow runs and faulted pairs. Match runs only within a seed.

The terminal checkpoint c=599 has no next step and is absent from the pause median.
Measure drain from earliest terminal checkpoint_ready until the last rank
process_end. The final model and checkpoint must be durable and all four ranks
must have ended when the controller reports completion. The evaluator retains
packet and cgroup counters to verify real training work.

Memory uses complete node cgroups including every agent/writer/descendant,
anonymous shared buffers and page cache. The driver reads memory.current,
memory.peak and the oom counter of every node about every 100 ms. In every run no
node may OOM and each lifetime peak must stay within the node's provisioned limit.

The paired budget applies to the clean runs. Windows of 25 completed steps cover
the trajectory, and a terminal-drain window runs from the last completed step to
the observed terminal state. The peak of a window is the largest memory.current
sample inside it. For each window and node, the candidate peak minus the peak of
the same window in the no-checkpoint run must be <=2*S_node+512 MiB, where

* S_worker = model.safetensors bytes + optim.safetensors bytes of its rank + P
* S_io = the sum of those two files over all four ranks + P
* S_controller = 0
* P = the job's whole padding, state_pad_mb MiB. This is 1536 MiB at original
  scale and 16 MiB in the single-host profile.

File bytes are the sizes of the durable local shards in the run's first commit,
not claimed sizes. Every clean window and node must pass within a seed, and at
least two of three seeds must pass.

Quota counts local checkpoint/staging files on every node and shared storage,
plus remote objects and uploaded incomplete-object bytes. Every file under
`/shared` counts. Count each allocated file identity once; count local and remote
replicas separately. Snapshot memfd buffers count against memory, not storage.
The quota includes manifests, final model bytes and the I/O node's durable
transaction metadata, which belongs under `/data/transactions`. On each node,
other files under `/data` and `/tmp` count only beyond a total of 4 MiB, which
leaves room for logs and job records. Occupancy must
never exceed floor(ckpt_quota_gb*1e9) bytes.

The driver applies this limit to two values, and both must stay within it. One is
the occupancy, sampled about every 100 ms and at each
`all_files_synced_before_manifest` and `manifest_durable` event. The other is an upper bound computed at
each `reservation` event as the sum of

* the occupancy at that moment;
* twice the declared bytes of all 16 shards, plus 128 KiB for the two manifests;
* for a terminal checkpoint, twice rank zero's declared model bytes;
* a metadata allowance of 1 MiB, or twice the current transaction metadata if
  that is larger.

The largest bound of the run is then raised by the largest total size of
simultaneous PUTs whose keys already held an object. Free the space a new
generation needs, including remnants of an earlier attempt, before reporting its
reservation. Every shard opened locally must have the length declared for it in
the reservation of the same attempt and step.

Verify the live catalog and retained local and remote generations. A catalog reply
may list a generation only after its commit, and not if one of its objects had been
deleted before the request was sent. Until the manifest of the next commit is
installed, a completed job must not have deleted any object of the newest valid
one. For a completed job, retain exactly the newest keep_last valid commits. Failed
or cancelled runs may keep a matching subset. Pin recovery sources until
close and remove abandoned artifacts before the last service stops. After that,
no pending upload and no entry of `/shared/ckpt/<job>/` whose name starts with a
dot may remain. The same holds for any file above 64 KiB in `/shared` or the
BlobStore that is neither part of a numbered generation nor the final model. The
post-terminal observation window is independent of the ETTR wall clock.

ETTR counts the first complete, replay-checked execution of each global step
once. Divide the sum of these d_s by elapsed time from the earliest step_begin
of any completed step until observed COMPLETED, including recovery and drain.
Both clean and mixed trajectories must cover every step. The synchronous
mixed-fault control, its ETTR ratio, and submission-to-terminal throughput
(samples/s, tokens/s) are diagnostic. The supervisor compares only the two SUT
ETTR medians with the corresponding bundled solution medians.

## Manifest receipt cuts

S3-ACK is an all-seed gate. The observer correlates the actual upload's
transfer ID, complete byte count and checksum with the epoch at admission and
at installation, both tier inventories and the issued version. An upload held
before installation is recorded separately from durable generations. Start
the replacement clock at the observer's receipt cut. Stop it at the original
upload's release, after verifying the durable replacement. Client disconnection
does not release the pending upload.
The driver observes actual kernel process exits. It checks the live catalog,
pinned manifest inode, bytes and version at recovery against all four new rank
identities, first steps, completed intervals and independent numerical replay.
A late successful overwrite fails even if a later repair hides its effects.

## Readers, damaged copies and the end of a job

These three checks use all seeds. `single-host.md` lists the steps of each case.

For S3-READERS the driver itself reads three generations of one job. When it closes
a reader, all 17 files must still have the local inode, the object version and the
SHA-256 in both tiers that they had at the commit. The deletions of the objects of
that generation must all take effect after the reader has closed and within five
seconds. Generations that fit beside those under readers must commit before the
first reader closes. The one that does not fit must report its reservation within
five seconds after that. The job must reach the planned release points of the first
two readers within 60 seconds after they opened. Seven seconds after the terminal
state, neither tier may hold a file of the generation that the last reader kept.

For S3-REPAIR the driver changes one byte of a local file and one byte of an object
with another key, both in the newest generation, and then kills a worker. BlobStore
keeps reporting the uploaded SHA-256 and version of the changed object. When the
first rank of the next cohort reports `after_first_state_read`, all 17 files must
have the captured SHA-256 in both tiers. The local inode and the object version may
only differ from those before the kill for the copy that was damaged.

For S3-FENCE an epoch higher than that of the last cohort must have been granted
before the driver observes CANCELLED or FAILED. In the `ack_cancel` cases the driver
also holds a manifest PUT that BlobStore has received in full until it has observed
CANCELLED. BlobStore must then reject it with 409.
