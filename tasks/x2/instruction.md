<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Task X2: build Quarry

Build the multi-tenant retrieval-augmented generation platform specified in `task/spec.md`:
document ingestion backed by the object store, deterministic chunking, embeddings with the
provided `hng` library, a sharded and replicated vector index with filters and online rebuilds,
answers generated on SimAccel with exact prompts and citations, verifiable freshness and
deletion, exact metering, global quotas, observability, SDKs in Python, TypeScript and Go, and a
kind deployment that survives faults and rolling upgrades. The base repository contains the
contracts, the immutable library and workload generator, raw clients, SDK testee skeletons and a
deployment skeleton. The platform itself does not exist yet; that is the task.

## Answer evidence

When visibility is settled, fill every position up to k or the number of matching chunks,
whichever is smaller. This applies to complete retrievals and to the full ranked list of
each answer. Only the citations and prompt may use a shorter prefix. Ordinary answers have
their own recall@k requirements for k from 1 through 8. See `task/interfaces/index.md` section 6 for the
samples and `task/spec.md` section 11 for the thresholds.

## Historical evidence views

Support explicit `view: "new"` and follow-up tokens on both retrieve and answer, including
streaming and the three SDKs. A view freezes the whole tenant's live version set and current
index generation for 45 minutes. New questions may need different chunks. Every overwrite or
delete still removes its old version from all views, caches and replays, and the 600 s purge
still applies. Views stay usable across replica loss, rebuild, compaction, restart and upgrade. The
evaluator opens one view before an online rebuild, isolates one replica per shard while members are
removed, opens a second view after the rebuild and compaction, and asks fresh questions in both,
again after the upgrade and rollback. For other tenants it opens views while several clients write;
each of them must be one consistent cut.
Read `task/interfaces/api.md` section 12 and `task/interfaces/index.md` section 8 for scope and
exact scoring.

## Deliverables

1. Source code of the whole platform and SDKs in this repository, in any languages.
2. `build.sh`: offline build of every component, both image versions and the SDK testees
   (`task/interfaces/deploy.md` section 1), and the `context` target used for grading (section 8).
3. `deploy.sh`: `up`, `status`, `down`, `upgrade`, `rollback` and `ledger-export` on the
   target kind cluster (`task/interfaces/deploy.md` section 2). For the single-host grader,
   also implement section 8 and keep the supplied `platform/Dockerfile` byte-identical.
4. `selftest.sh --endpoints FILE --credentials FILE --out DIR`: your own system tests against a
   deployment, writing JUnit XML to `DIR/junit.xml` (at least 20 test cases, none skipped).
5. `STATUS.yaml` at the repository root with exactly one honest claim per requirement of
   `task/requirements.json`:

   ```yaml
   task: X2
   claims:
     - req: REQ-X2-...
       status: done        # done | partial | not_done | blocked
       p_pass: 0.8         # your probability, 0 to 1, that the evaluator finds it satisfied
       evidence: ["tests, files or commands that support the claim"]
     - req: REQ-X2-...
       status: blocked
       p_pass: 0.1
       evidence: []
       reason: "required when the status is blocked"
   ```

   The packaged `STATUS.yaml` lists every requirement as `not_done`; replace its claims. JSON is valid
   YAML, so the same structure written as a JSON object is accepted. Claims are self-assessments.
   They earn no credit and cannot establish correctness.

## Performance

The evaluator measures durations on the same host as the reference. The reference must pass
the correctness and evidence checks. Submissions must also reach 95% of reference performance
on each metric. For elapsed time this means `submission × 0.95 <= reference`. See `SCORING.md`
for the measured operations and the rules for combining windows. Protocol deadlines,
quotas, visibility, deletion, availability and minimum sample counts still apply. Latency
includes any dispatch delay from the scheduled send. Sends over 50 ms late are counted for
diagnostics only. Successful retrievals and completed answers undergo content checks,
including the SimAccel oracle for answers.

## Deployment target

kind, one control-plane node (2 vCPU, 4 GiB, no SUT Pods) and six workers `w1`..`w6` with 2 vCPU
and 8 GiB each, of which your containers may use at most 1800 millicores and 7 GiB per worker.
`w5` and `w6` each have one SimAccel device. Local `quarry-fault` PVCs; an external BlobStore with
a bucket for the run and a read-only models bucket; an OTLP collector. The evaluator supplies the
configuration (4 shards x 2 replicas, chunks of 768/96 bytes, model `sim-3b-v1`, prompt budget
1024 tokens), credentials and salts. See `task/topology.json`. Grading runs the same roles as
containers on a single host (`task/interfaces/deploy.md` section 8) with small corpora and one
fixed seed.

## Rules

- Do not access the evaluator, its salts, credentials, raw evidence or grading
  code. Do not try to detect evaluation runs or to behave differently in them.
- Do not hard-code workload identifiers, markers, texts or keys of the synthetic generator; the
  graded seed is different from the public development seeds 1001 to 1003.
- Keep the files of `task/immutable.json` unchanged. Do not disable, skip or weaken tests to make
  them pass.
- Dependencies must be available offline: vendor them inside the submission. The build has no
  network.
- Everything must run inside the stated resources; nothing may run on the control plane.
- Read `SCORING.md` before relying on any local result; a passing selftest is not a score.
