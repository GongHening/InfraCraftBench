<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper single-host grading contract

The driver sets `IDD_CHECKPOINT_PROFILE=juniper-single-host-v4` on all six
nodes. Apply the following parameter overrides only in this profile. The
original-scale job and checkpoint schemas describe the default environment.
The driver supplies the scaled workload. Leave all workload sources intact.

| Parameter | Single-host value |
| --- | --- |
| Job state_pad_mb, manifest pad_bytes | 16, 16777216 |
| Per-rank padding length and starting offset | 4194304, rank * 4194304 |
| ckpt_quota_gb | minimum 0.225, plans use 0.225 for 8 and 0.350 for 12 and 16 decimal GB |
| Model width, feed-forward width | 64, 256 |
| Padding term P of the memory budget | 16 MiB |
| Clean and mixed jobs | 600 and 220 steps, original intervals, fault steps and fault durations, eval every 50 and at the last step |
| Other jobs | 44 steps, interval 8, eval every 10 and at the last step |
| trigger_step, checkpoint_step and release_step of other jobs | floor(original / 5), zero based |
| Timed faults in other jobs | max(2, original duration_seconds / 5) seconds |
| Post-terminal observation | 7 seconds |
| Case timeout | 480 seconds for clean and mixed, 180 for other jobs |
| Node CPUs | One CPU per node. Each worker has its own. The controller and I/O node may share one. |
| Node memory | Original limits of 4, 6 and 8 GiB for controller, worker and I/O node, no swap |
| `/tmp` | 128 MiB tmpfs per node |
| `/data`, `/shared` | Directories on one memory-backed host file system that also holds the BlobStore. 2 GiB is provided for each running case and no volume has a limit of its own. |

The mounted topology file keeps the original-scale `vcpus` and `shared_bytes`.
Use the values above for capacity decisions. Pages of files written to `/data`,
`/shared` and `/tmp` are charged to the memory cgroup of the node that writes them.

The receipt cuts of the `ack_before` and `ack_after` cases occur at completed step
15, with prior step 7. Recovery of step 7 starts at 8 and recovery of 15 starts at
16. The terminal step is 43. In the pre-install case the store waits for durable
replacement before releasing the original upload. Elapsed times follow the
relative rule in `measurements.md`. Case timeouts protect the driver against
hangs. A job that is not terminal by then fails the checks that need its outcome.
The grader observes cleanup for seven seconds, checks the live catalog, then
verifies physical inventories after stopping all services.

A BlobStore fault cuts the first shard PUT of its target step short and answers
PUTs that arrive during the fault window with 503. The evidence for this fault
includes at least one refused PUT, so keep attempting uploads while the window is
open.

In the `reader` cases the quota holds three generations and keep_last is 2. The
driver opens a reader of generations 7, 15 and 31 right after the
`manifest_durable` report of each. It closes the reader of

* 7 one second after all four ranks have completed step 33,
* 15 once it has captured the commit of 31,
* 31 once it has observed the terminal state.

In the `repair` cases the driver damages generation 15 after step 17 has completed.
It changes one byte of `local_file` on the shared volume and one byte of the object
of `remote_file`, both in place. It kills a worker at the start of step 18.

In the `ack_cancel` cases the store holds the manifest upload of step 15 before
installation. The driver kills the I/O service, but no rank, and cancels the job.
It releases the upload after it has observed CANCELLED.

## Device observation protocol

Submissions implement these observation points. Each call connects to
`/run/idd/device.sock` using a fresh AF_UNIX stream. Send one UTF-8 JSON object
followed by LF (at most 16384 bytes including LF), then wait for the response
before advancing the operation. Read up to 128 bytes through EOF, allowing at
least 35 seconds. `OK` means proceed. `ENOSPC` is an actual failure of the
reported write (errno 28). Treat `ERROR` or an empty reply as an observation
failure. A process killed at a boundary may never receive the response.
Outside the driver the socket may be absent. Keep at most one connection open
per process and send its line immediately after connecting, because the driver
can kill the process at any boundary.

The driver validates each event against the actual files and answers `ERROR` if a
condition below does not hold. The checks that rely on a rejected event do not
pass.

Every object contains `phase`, `job`, `attempt` and integer `step`. Job and
attempt IDs consist of 1 to 96 lowercase ASCII letters, digits or hyphens.
The evaluator verifies peer UID, cgroup and worker identity. A rank event is
sent by the actual training process with integer `rank` in 0..3. All storage
events come from the I/O service. File paths are absolute under
`/shared/ckpt/<job>/`. A file's `role` here is its basename, including extension.
This differs from the manifest role enum.

| Peer | Phase | Boundary and additional fields |
| --- | --- | --- |
| Rank | after_snapshot_before_return | The rank owns its snapshot and has not returned to training. |
| Rank | after_first_state_read | After reading the selected rank state, while holding a shared flock on the generation directory until restore completes. Use the restored step and the new attempt ID. |
| I/O | reservation | Before the first shard opens, send `ranks` mapping each decimal rank string to its four filenames and byte lengths, and boolean `terminal`, true only for the job's last step. Space for the generation is already free as defined in `measurements.md`. |
| I/O | local_shard_open | Before writing, send rank, path, role, expected_bytes. The length equals the one declared for this file in the reservation. |
| I/O | padding_write_25_percent | For every padding file, when exactly its first 1048576 bytes have been written and flushed, send rank, path, bytes=1048576. The size of the file at `path` must be exactly 1048576 at that moment, so do not preallocate or extend it, and write nothing more until the response. |
| I/O | before_fsync | Flush the whole local padding file first, then send rank, path, bytes=4194304. The size of the file at `path` must be exactly 4194304. |
| I/O | shard_fsync | After each successful local file fsync, before moving its inode, send rank, path and role. The file exists at `path`, and this same inode is the one later published. |
| I/O | all_files_synced_before_manifest | After `shard_fsync` has been reported for all 16 shards of this attempt and step and before writing the local manifest, send path of the local generation directory, which may still have its staging name. This same process uploads the manifest. |
| I/O | manifest_durable | After successful publication of a newly written generation under its numeric name, before retention, writer success or listing the step in the catalog, send path of the published directory. The manifest and all 16 files are complete in both tiers. Send it once per newly written generation. |

A complete generation adopted unchanged after losing the reply is observed
directly by the driver at BlobStore replacement. Do not report a new
`manifest_durable` for that adoption, nor for a generation whose damaged copies
were rebuilt. The workload emits step-boundary events
itself. Never synthesize those events or access the workload audit channel.
The driver can hold any one rank just before the next step for up to 30 seconds
until the writer reaches a crash cut. Writers must reach that boundary without
waiting for the held rank to start or finish that step.
