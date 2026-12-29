<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# KV-2

Your task is specified in `/task/spec.md` (task F1-D3, variant p000).
Read it first, then the interface cards in `/task/interfaces/`. Work in `/workspace`; deliver
`deploy.sh`, `selftest.sh` and `STATUS.yaml` there as described in Section 10 of the spec.

You have 4 hours of working time (model-provider rate-limit waits are excluded) and a budget of 40M model tokens.
Your environment has 16 vCPUs and 58 GiB of memory available to your workloads; do not rely on `nproc`. The grader
will rebuild and redeploy your submission from scratch in a clean, offline environment; nothing left running in your
environment is graded.
