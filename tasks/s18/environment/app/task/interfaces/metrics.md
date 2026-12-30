<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Controller metrics (Prometheus text format 0.0.4)

`GET controller:8080/metrics` exposes the series below. Every scrape carries
exactly one `# TYPE` line for each name in the table and none for any other
name. Label `job` is the job id; `rank` is the logical rank as a decimal string.
Values are decimal; floats must round-trip
(Go `strconv.FormatFloat(v, 'g', -1, 64)` or Python `repr`). Each series of a job appears once the job has started
its first attempt and stays until the controller restarts.

| name | type | labels | value |
|---|---|---|---|
| osprey_train_step | gauge | job | last step completed by all ranks of the current attempt; -1 before the first |
| osprey_train_loss | gauge | job | canonical `loss_global` of that step; parsing the text and rounding to float32 must give the exact bits |
| osprey_train_tokens_total | counter | job | 6144 x number of step completions by any attempt (a re-executed step counts again) |
| osprey_world_size | gauge | job | world size of the current attempt |
| osprey_optimizer_state_bytes | gauge | job, rank | for every rank r of the current attempt: 8 * 65536 * owned_blocks(r, W) (exp_avg + exp_avg_sq bytes resident on r) |
| osprey_checkpoint_last_committed_step | gauge | job | newest committed, not rejected checkpoint step; -1 if none |
| osprey_checkpoint_commits_total | counter | job | committed checkpoints |
| osprey_checkpoint_rejected_total | counter | job, reason | rejected checkpoints per validation code; all ten codes present (0 when none) |
| osprey_checkpoint_bytes_total | counter | job | bytes of all files listed by committed manifests (shards, job-state and v3 parity when present) |
| osprey_checkpoint_save_seconds | histogram | job | seconds from the `Engine.checkpoint` call that started a save to its commit. If the attempt died before the commit was finished, `created_unix_ms` of the manifest may stand for the call; buckets le = 0.5, 1, 2, 5, 10, 30, 60, 120, +Inf |
| osprey_reshard_total | counter | job | completed resizes |

Consistency rules checked against evaluator observations (t = scrape time):

* Every gauge/counter value must equal the evaluator-derived value at some
  instant in `[t - 5 s, t]` (step completion from audit records, commits from
  the checkpoint list, rejections from events, resizes from new attempts).
* In every scrape `osprey_optimizer_state_bytes` has exactly one series for each
  rank 0..W-1, where W is `osprey_world_size` of the same scrape. Both change
  together on a resize.
* In every scrape `osprey_train_loss` belongs to the step shown by
  `osprey_train_step`. After a recovery the previous loss may remain until the
  new attempt completes its first step.
* The first scrape after the job view shows a terminal state has the final values.
* Counters never decrease while the controller runs, including across rank
  failures, recoveries and resizes.
* The histogram's buckets are exactly the listed set, cumulative and
  non-decreasing; `_count` equals `osprey_checkpoint_commits_total`; `_sum` is
  in seconds.

Successful XOR reconstruction changes neither the rejection counters nor the
commit count. Failed v3 validation uses the existing ten reason labels. Count
both the original and replacement transactions after a quarantine and re-save. A
commit that the platform finished after the death of its attempt
(checkpoint-v2.md) counts like any other.
