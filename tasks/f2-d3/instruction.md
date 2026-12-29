<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# INF-2

Your task is specified in `/task/spec.md` (task F2-D3, variant p000).
Read it first, then the interface cards in `/task/interfaces/`. Work in `/workspace`; deliver
`deploy.sh`, `selftest.sh` and `STATUS.yaml` there as described in Section 10 of the spec.

You have 4 hours of working time (model-provider rate-limit waits are excluded) and a budget of 40M model tokens.
Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.

## Single-host grading

The in-flight limit is **32** chat completion requests.
The overload probe opens up to **40** requests. See `/task/single-host-params.json`.

The build has no network or package mirror. Include your dependencies in the submission.
For Go, `/workspace/vendor/modules.txt` lists the supplied modules. If you use this tree,
keep `go.mod` consistent with it and build with `-mod=vendor`. No modules are added when
your submission is graded. The starter does not include `idenv` or the grading runtime.
