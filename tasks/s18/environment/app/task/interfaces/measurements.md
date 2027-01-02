<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Measurement definitions

All clocks come from the evaluator's monotonic timestamps for audit, process,
filesystem, fault and API observations. The single-host profile uses the
schedule in `faults/plans.json`. Functional checks apply to every
seed, including the reference run. A submission must reach at least 95% of
the correct reference's performance on the same machine and configuration for
each applicable metric. For throughput, `candidate >= 0.95 * reference`. For
durations, `candidate * 0.95 <= reference`. The supervisor compares the two
runs. The reference run itself has no speed requirement. The watchdog is
800 s for `large_state` and 600 s for every other case. A job that has
not reached a terminal state by then is cancelled
and fails the checks of its case.

## Single-host metrics

An attempt's `E_s` is the last rank's observed `step_end` at step s. Durations
below use nanoseconds. For each seed take the largest duration of each kind
over all indicated events. Report the median across the two seeds for each
duration and for throughput. Missing measurements have no numeric substitute.

* `start_ns` and `stop_ns` cover both invocations on every node. After the
  successful stops the evaluator also inspects the nodes for leaked processes.
* `terminal_drain_ns` runs from the last `step_end` to the first observed
  terminal state, over all training cases that every seed runs. Rank exit,
  manifest publication and directory durability must precede successful
  completion.
* `checkpoint_pause_ns` covers the five held checkpoints in the clean W=4
  case at steps 3, 7, 11, 15 and 19. Let `d_s = E_s - E_(s-1)` for s from 1
  to 23. Let m be the median of d for steps whose preceding step was not held.
  Each pause is `max(0, d_(c+1) - m)`. The separate overlap check requires
  return before release, a full next step before durability, and serialized
  checkpoint writes.
* `clean_tokens_per_second` measures clean W=4 steps 2 through 23 as
  `22 * 6144 * 1e9 / (E_23 - E_1)`. The independent Gloo comparator remains
  a trajectory check. Its timing ratio and the W=6 to W=4 resharding rate
  ratio after warm-up are diagnostics.
* `writer_restart_ns` measures the time from a verified writer kill to a
  successful ready status observation with a different live PID. The evaluator
  waives this comparison only when it verifies that the reference used no
  separate writer on any seed. If the reference has a measured restart time,
  the submission must have one too.
* `rank_rejoin_ns` measures rank kill to first authenticated successor process
  in `retention` and `stripe_fallback`.
* `resize_ns` measures request to first full step at the new world size in
  `reshard` and `resize_inflight`. `stripe_resize_ns` measures the same
  interval in `stripe_import`.
* `stripe_recovery_ns` measures rank kill to the first full step after
  restoring the repaired fallback in `stripe_fallback`.

## Attempts and daemons

The start of a rank process is the start time that the kernel records for it.
An attempt overlaps its successor if one of its processes still exists when a
process of the successor connects to the audit socket, or if a request of one of
its processes to `/shared/osprey/ckpt` begins or ends more than 50 ms after the
first process of the successor started. The same limit applies to the manifest
renames of an attempt.

In `commit_crash`, the step directory must be durable before the first
successor process starts. The evaluator requests the resize as soon as the
second attempt appears. A resize of a running step cannot demonstrate a
stop before the first step. When the request overlaps the first step's start
or the sync falls inside the kernel's process-start clock tick, the evaluator
may repeat the case once under the original watchdog to resolve the affected
observation. The original performance sample and any failures stand. An
unresolved observation stays inconclusive.

The evaluator kills an agent only after `status` named a process that listens on
the `agent_port`. The replacement time runs from the kill to the start of the
first `status` command that reports a ready node with another live process on
that port.

## Memory (MEM-001..003)

Each node, the controller included, is a cgroup v2 with `memory.max = 4 GiB`
covering every platform daemon, rank process, descendant, anonymous/shared
memory, tmpfs file (`/data`, `/tmp`) and page cache on the node. During each case
the evaluator reads `memory.current`, `memory.peak`, `memory.max` and the
`oom_kill` count of `memory.events` of every node about every 100 ms.

Footprint probe `F(node, k)`: once per evaluation and table size, before any
deployment, the evaluator runs its own probe process in a separate 4 GiB
container on each worker's CPUs: it imports the frozen runtime, builds
OspreyLM(k), runs one canonical slot forward and backward with the memory path
enabled, keeps parameters and gradients alive for 5 s and exits. `F` is the
`memory.peak` of that container.

`S_W` = largest canonical shard of world size W in elements (flat-layout.md).
The windows are:

* save: `[checkpoint_call(c), D_c + 2 s]` of every committed checkpoint, where
  `checkpoint_call(c)` is the first rank's call and `D_c` is the first fsync of
  the step directory after the rename of the manifest;
* restore: from the first `process_start` record of an attempt, or the first
  checkpoint read by one of its rank processes if that is earlier, to `E` of its
  first step. An attempt that completes no step has no such window;
* steady (clean, resharding and large-state runs): each single-step interval
  `[E_(s-1), E_s]` of an attempt with at least five completed steps, except the
  attempt's first two and last two completed steps, that overlaps no restore
  window and no interval `[checkpoint_call(c), D_c]`.

The limits apply to every `memory.current` sample of all six workers taken inside
a window, with W the world size of the window's attempt: steady
`current - F <= 16*S_W + 384 MiB`; save and restore
`current - F <= 28*S_W + 384 MiB` (bytes). Every window needs at least one
complete scan of all six workers, including idle workers. The evaluator
timestamps the beginning and end of each scan and uses only scans wholly
inside the window, including its endpoints. Each worker needs its own
footprint. Every node in every case must have `memory.peak <= 4294967296`
and no `oom_kill`.

The large-state run has 12 steps, one warm-up step, and one checkpoint at
the end of each attempt. The evaluator requests W=4 when the W=6 job view
first reports `last_completed_step >= 4`. If seven steps finish before the
ranks observe the request, the immutable workload waits before step 7,
polling `should_stop()` until the controller signals a stop. The workload
does not initiate the stop. The first attempt must therefore complete five
to seven steps, and the W=4 successor must complete all remaining steps.
Each size must provide at least one steady window as well as save and
restore observations. A scan of another window or size cannot fill a gap.

## Sharded updates (MEM-002)

In the clean, resharding and large-state runs the evaluator checks every
rank's update on every step, including warm-up and the steps adjoining a
resize. The callback in engine.md accepts ordinary CPU `torch.Tensor` or
`torch.nn.Parameter` blocks (one-dimensional, contiguous float32). The
rank must supply exactly its active blocks from flat-layout.md. The evaluator
checks the reduced gradient, the parameters and both moments before and
after the update, the group, the exact learning rate and the incremented
group counter against the independent slot-ordered replay. Inputs come
from the initial or imported state on the replay's first step and from
the preceding step's output thereafter, including across a resize.

The following byte rules apply to each rank and step. They cover the two
moment sections and the reduced gradient presented to AdamW. The model,
per-slot gradients, communication and checkpoint buffers remain subject
to the cgroup limits.

* Moment blocks need distinct, non-overlapping byte ranges. A reduced
  gradient block must be disjoint from all moment blocks. A rank may reuse
  gradient scratch between calls, pack sections in one allocation or split
  a section across multiple allocations.
* Count the entire underlying PyTorch storage of each operand, including
  any unused space. A storage used by d of these three sections may span
  at most `4*d*S_W` bytes. The union of the backing stores may span at most
  `12*S_W` bytes. Equal-size buffers padded to the largest shard are allowed.
  The workload retains storage references until the step returns, so views
  of a whole replicated vector and separate allocations are both measurable.
* Only the owner may retain the reduced gradient and optimizer state for
  its blocks. No additional full replicas are permitted. The callback
  observes the actual update operands. The cgroup measurements bound other
  memory but cannot identify every additional allocation.

## Restore read volume and parity

* Restore read volume: bytes returned by reads of the shard files of the
  restored checkpoint to the new attempt's rank processes in the resharding run
  (RSH-005); `P = 4*n_pad`.

For v3, count parity I/O and all validation or reconstruction buffers in the
same windows and memory limits. The single-host profile checks actual parity
reads on restore and fsync before manifest publication at the grader's FUSE
mount. The grader checks delivery of each scheduled per-worker fault, including
the end of each hold. Restore holds require at least one participating reader
on the controller or a worker. Only successful reads of the restored checkpoint
between the rank kill and the successor's first completed step count. A
fault that `faults/plans.json` marks as optional depends on how the platform
does its I/O and need not occur. A check without its required storage
observations does not pass. Use ordinary file I/O and explicit file and
directory fsync. The single-host mount uses direct I/O and does not support
memory mapping, special files or links. The import subtree is read-only.
Read-only reconstruction forbids any write to the damaged checkpoint, including
a temporary repair followed by undo.
