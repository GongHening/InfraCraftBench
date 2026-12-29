<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Platform (not implemented)

This directory is intentionally empty of implementation. Nothing here serves the API,
schedules jobs, buffers experience, publishes weights or supervises the rollout and
trainer processes. Implementing it, in any languages you choose, is the task.

The fixed boundaries are: the public API (task/interfaces/platform-api.md), the `rlrt`
library imported by the immutable scripts (task/interfaces/rlrt.md), the object layout
in the evaluator object store (task/interfaces/weights.md), the reward service protocol
(task/interfaces/reward.md), observability (task/interfaces/observability.md) and the
kind deployment contract (task/interfaces/deploy.md).
