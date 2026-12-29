<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Audit channel

`/run/rlpost/audit.sock` is a SOCK_STREAM UNIX socket served by the evaluator collector on
every worker node. A record is compact UTF-8 JSON plus one newline, at most 65536 bytes,
with `protocol: rlpost-audit-v1`, a per-connection `seq` from 0, `role`, `event` and the
identity fields (audit.schema.json). The collector reads the peer's kernel credentials,
verifies the executable, command line and script hash of the immutable entry script,
stamps a monotonic receive time and keeps the records outside the SUT. Participant
processes never open the socket, never import or emulate `audit.py` and never forward,
delay or rewrite records. A rejected connection or record is a recorded violation.

| Role | Events (payload) |
|---|---|
| trainer | `trainer_start` (seed, initial_version, total_updates, max_staleness, start_update, param/optim/extra digests, runtime, threads), `batch_begin` (update, version_in, groups: job_id, position, prompt_id, version, record_sha256), `update_done` (update, version_out, digests, loss_hex, mean_reward_hex), `commit_begin`, `commit_done`, `stopped`, `trainer_end` |
| rollout | `rollout_start` (node, runtime, threads), `policy_loaded` (job_id, version, param_sha256), `group_begin` (job_id, position, prompt_id, version, sample_keys), `group_done` (record_sha256, work, rewards_hex), `group_submitted`, `probe_done` (request_id, prompt_id, version, sample_index, sample_key, response_sha256), `rollout_end` |

The evaluator joins these records with its own object-store, reward-service, HTTP,
process and cgroup observations and with an independent replay. Records are evidence of
what the immutable code computed and in which order; they are never a PASS signal and
the evaluator never reads them from the participant's storage.
