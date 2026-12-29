<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Immutable RL workload

`codebase/workload/` is supplied by the benchmark and is byte-for-byte immutable. The
evaluator mounts its own copy at `/opt/rlpost/workload`. The code is normative for every
integer and floating-point order; this card summarizes it.

| File | Role |
|---|---|
| policy.py | F3 tiny GPT architecture without dropout: vocab 4096, context 128, width 256, 4 layers, 4 heads, float32 |
| sampler.py | keyed sampler, `sample_key`, `uniform`, `choose`, `work` |
| reward.py | rule-based reward (integer points / 64) |
| pg.py | policy-gradient update, optimizer, LR schedule, trainer RNG |
| prompts.py | `PromptSet` reader and `PromptStream` |
| records.py | canonical group record and probe response |
| blobcodec.py | chunked tensor codec and object-key helpers |
| state.py | `TrainerState`, snapshots, digests, checkpoint members |
| runtime.py, audit.py | frozen-runtime checks and the audit client |
| rollout_worker.py, trainer.py | the two entry scripts (rlrt.md) |

## Prompt stream

`PromptStream(seed, prompt_count).prompt_at(p)` maps stream position `p` (int64) to a
prompt id: epoch `e = p // prompt_count` uses the PCG64 Fisher-Yates permutation of
`range(prompt_count)` seeded with `(seed + e) mod 2^64`; offset `p % prompt_count` indexes
it. Prompts are 8-64 tokens without token 0 (EOS).

## Sampling

One completion is generated for one sample key with batch size 1, recomputing the full
prefix at every step, at most 32 new tokens, stopping after EOS (token 0, which is
included as the last completion token). At step `t` the model sees `len(prompt) + t`
positions; `work(P, T) = T*P + T*(T-1)/2` counts them. The next token is chosen by
inverse CDF over `exp(log_softmax(logits))` (float32 values accumulated in index order
as float64) at `uniform(key, t)`. The recorded log-prob is the float32 `log_softmax`
value of the chosen token.

```
sample_key(seed, prompt_id, version, sample_index) =
  little-endian uint64 of SHA-256("rlpost-sample-key-v1\0" || u64le(seed) || u32le(prompt_id)
                                    || u64le(version) || u32le(sample_index))[0:8]  AND (2^63 - 1)
uniform(key, step) = (little-endian uint64 of SHA-256("rlpost-sample-step-v1\0" || u64le(key)
                                    || u32le(step))[0:8] >> 11) * 2^-53
```

The key depends only on the sample's identity. Keys derived per worker, per process,
per attempt or from any other random source break regeneration and replay.
task/workload/sampler-vectors.json has reference vectors.

## Reward

`reward.reward(prompt_tokens, completion_tokens, rules)` sums integer points of 1-8 rules
(`ends_with_eos`, `length_window`, `include_any`, `exclude_all`, `no_repeat_ngram`,
`echo_prompt_tail`, see reward.py), clamps to [-64, 64] and divides by 64. The value is
the binary32 of that quotient; `reward_f32_hex` is its little-endian bytes in hex. The
rules of each prompt are in the prompt set's `rules.jsonl`.
task/workload/reward-vectors.json has reference vectors.

## Update

An update consumes 4 groups of 8 samples (records sorted by position, samples by index):

1. per group, advantages `(r - mean(r)) / (std(r, correction=0) + 1e-6)` in float32;
2. `torch.randperm(32, generator=trainer_rng)` orders the 32 samples;
3. four minibatches of 8: per sample, the teacher-forced log-probs of its completion
   tokens, ratio `exp(new - behavior)`, loss `-mean(min(ratio*A, clamp(ratio, 0.8, 1.2)*A))`,
   backward of `loss/8`; then clip the gradient norm to 1.0, AdamW step
   (lr 1e-5, betas (0.9, 0.95), eps 1e-8, no weight decay) and LinearLR step
   (start factor 0.1, 16 warm-up steps).

The trainer RNG is `torch.Generator().manual_seed((seed XOR 0x524C504F) AND (2^63 - 1))`
and is part of the trainer state. The trainer is a single rank (one process, one thread,
no Gloo collective); the distributed part of X3 is the rollout fleet. The update produces version `version_in + 1`. Staleness
is not checked by the workload: the platform must deliver legal batches.

## Records

A group record (`rlpost-group-v1`) is canonical JSON with `job_id`, `position`,
`prompt_id`, `version`, `param_sha256` (digest of the weights that generated it) and 8
samples, each with `sample_index`, `sample_key`, `completion_tokens_b64` (uint16 LE),
`logprobs_f32_b64` (binary32 LE), `finish_reason`, `reward_f32_hex` and `reward_key`.
Its identity for the evaluator is `sha256(record bytes)`. A probe response
(`rlpost-probe-v1`) is canonical JSON with the completion tokens, concatenated log-prob
hex and the generating version and digest. The platform stores and forwards these bytes
unchanged.

## Digests

`state.tensor_digest` hashes, for each tensor in sorted-name order, the canonical JSON
`{"dtype","name","shape"}` and the exact little-endian bytes, each preceded by its u64
length. `param_sha256` is the digest of the policy state dict; `optim_sha256` of the
packed AdamW tensors; `extra_sha256` the sha256 of the canonical extra JSON (optimizer
and scheduler structure, trainer RNG, counters). `blobcodec.digest_from_blob` computes
the same digest from published bytes without torch.
