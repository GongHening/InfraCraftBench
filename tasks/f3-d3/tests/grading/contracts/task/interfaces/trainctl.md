<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# `trainctl` CLI

Every command supports `--json`. JSON success is one object on stdout; diagnostic
text goes to stderr. Non-JSON output may be human readable. Error output is one
object on stderr: `{"error":{"code":"INVALID_SPEC","message":"...","retryable":false}}`.
Exit codes: 0 success, 2 INVALID_SPEC/INVALID_ARGUMENT, 3 NOT_FOUND,
4 INVALID_STATE, 5 UNAVAILABLE (retryable true), 1 other INTERNAL failures.
A job file that cannot be parsed, repeats a YAML key, or violates `job.schema.json`
is INVALID_SPEC. An unknown command or flag, or an out-of-range option value such as
`--limit 0`, is INVALID_ARGUMENT. When a `--json` command fails, stdout stays empty
and stderr holds only the error object. While the controller cannot be reached, for
example after `deploy.sh stop`, a command fails with UNAVAILABLE. Never interpolate a
job field into a shell command. YAML object keys and JSON types are exact.

`checkpoints` finishes within 10 s, a rejected `submit` within 15 s, `cancel` and
`resume` within 30 s, and every other command within 60 s. Every HTTP request is
answered within 3 s. `cancel` returns only when the job is CANCELLED and none of its
ranks is alive.

| Command | JSON result |
|---|---|
| `submit FILE --json` | `{job_id,state}`; state is PENDING or RUNNING; ID is durable before acknowledgement |
| `status JOB --json` | Job object from jobs.yaml |
| `logs JOB --after-offset N --limit N --json` | `{items:[{offset,attempt_id,rank,stream,text}],next_offset}`; stream stdout/stderr, monotonically increasing byte-record offsets, exclusive after-offset (default -1), limit 1..1000 (default 100) |
| `metrics JOB --from-step N --limit N --json` | Metrics page; defaults 0 and 100; limit 1..1000 |
| `checkpoints JOB --json` | `{items:[Checkpoint...]}` ordered by step ascending |
| `events JOB --after-seq N --limit N --json` | Event page; defaults -1 and 100; limit 1..1000 |
| `cancel JOB --json` | Job object; repeated cancellation returns the same terminal state |
| `resume JOB --json` | Job object in PENDING or RUNNING, same ID; only FAILED/CANCELLED eligible |

Log records cover every rank of every attempt of the job. Concatenating `text` in
offset order gives, for each rank and stream, exactly what the worker wrote, including
newlines and the output of an attempt that was killed. Only a loss of power may cut the
end of the output of the attempt it ended, and never a record that a query has returned.

`name` is a label, not an identity or idempotency key. Repeated submit creates a
new job; repeated resume of an active job gives INVALID_STATE. A queued cancel
does not start a worker. Cancelling SUCCEEDED or FAILED is INVALID_STATE. An
unknown ID is NOT_FOUND. Resume reuses the stored spec, including max_steps and
seed; it never silently changes them. The D3 public HTTP API accepts GET only;
mutation methods return HTTP 405. Private CLI control transport is unrestricted.

When no more rows remain, `next_step`/`next_seq`/`next_offset` is null. A nonterminal
page's cursor refers to the last returned item (events/logs use exclusive cursor)
or last step plus one (metrics uses inclusive cursor). Paging must not repeat or
omit rows in a quiescent snapshot. All timestamps are integer Unix milliseconds,
all durations are seconds, all steps/cursors are integers, and JSON NaN/Infinity
are prohibited. Losses in this workload are finite; a nonfinite worker failure
must be reported as a failed job, not a JSON success with NaN.
