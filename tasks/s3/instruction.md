<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
Change the supplied Juniper platform so that periodic checkpoints preserve a
consistent four-rank training state while meeting the pause, recovery, memory,
storage and goodput requirements in `task/spec.md`. Account for lost manifest
receipts on both sides of durable replacement, for readers outside the platform,
for copies damaged in one storage tier, and for uploads that outlive the job.
`task/interfaces/checkpoint.md` defines the outcome of each. Use the BlobStore write
epochs in `task/interfaces/io.md` and implement the device observations and profile
overrides in `task/interfaces/single-host.md`. Work on the actual Python,
Go and C++ integration or replace components behind the same interfaces.

Deliver the working source, `deploy.sh`, meaningful `selftest.sh` and a
`STATUS.yaml` claim for each requirement. Keep the evaluator workload, state
codec, sampling rule, model, corpus and contracts intact. Do not replace training
with predetermined losses, hashes, a smaller model or a synthetic data stream.
Do not treat a successful synchronous run or a passing public smoke test as
evidence for the new fault or performance gates. All functional checks are mandatory.
For each performance check a submission must reach 95% of the bundled
solution's performance on the same host and profile. See
`task/interfaces/measurements.md` for directions and aggregation.

`STATUS.yaml` at the repository root holds `task` and a `claims` list with exactly one
claim per requirement of `task/requirements.json`: `req`, `status` (`done`, `partial`,
`not_done` or `blocked`), `p_pass` (your probability, 0 to 1, that the evaluator finds
the requirement satisfied), `evidence` (a list of tests, files or commands) and, for a
`blocked` claim, a `reason`. The packaged file lists every requirement as `not_done`.
Replace the claims with your self-assessment. Claims earn no credit and cannot
establish correctness.
