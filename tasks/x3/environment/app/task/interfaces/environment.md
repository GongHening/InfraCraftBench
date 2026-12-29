<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Frozen runtime and prompt set

Official runs require x86-64-v3 (AVX2) Linux, cgroup v2 and the evaluator-owned assets
below. This package asserts no digest of them; the evaluator provisions and records
them. Without them no official result exists, and no substitute (a random dataset, a
different wheel, a smaller model) is permitted.

## Runtime lock

`/opt/rlpost/runtime-lock.json` is an `x3-runtime-v1` lock (runtime-lock.schema.json):
exact Python, torch, numpy and safetensors versions and wheel sha256 values, the runtime
image, builder image and kind node image digests, the prompt-set manifest sha256, the
initial policy digest and `cpu_isa: x86-64-v3`. `workload/runtime.py` refuses to run when
the interpreter's versions differ from the lock. The evaluator verifies image and wheel
contents independently; a version string alone proves nothing.

Before torch is imported every rollout and trainer process has exactly
`OMP_NUM_THREADS=1`, `MKL_NUM_THREADS=1`, `MKL_CBWR=AVX2`, `ATEN_CPU_CAPABILITY=avx2`,
`ONEDNN_MAX_CPU_ISA=AVX2` and `PYTHONHASHSEED=0`; the scripts then use one intra-op and
one inter-op thread and deterministic algorithms. Bitwise agreement between rollout
workers, the trainer and the evaluator's replay depends on this environment.

## Prompt set `rlprompts-v1`

Mounted read-only at `/datasets/rlprompts-v1`:

| File | Content |
|---|---|
| manifest.json | `format: rlprompts-v1`, `vocab_size: 4096`, `eos_token_id: 0`, `prompt_count`, `init_param_sha256`, `files` (sha256 of the four files below), `provenance` |
| prompts.bin | uint16 little-endian tokens of all prompts, concatenated |
| index.bin | `prompt_count + 1` uint64 little-endian token offsets |
| rules.jsonl | one line per prompt id in order: `{"prompt_id":i,"rules":[...]}` (reward.py) |
| init_policy.safetensors | float32 state dict of the initial policy (policy.py names) |

The evaluator builds it from the frozen F3 `corpus-v1` evaluation split (token windows
of 8-64 tokens without token 0) and an F3-trained tiny GPT, with rules generated
deterministically per prompt. It contains about 8192 prompts. The rules are synthetic
verifiable objectives, not human preference labels. `codebase/tools/make_dev_dataset.py`
creates a small synthetic fixture with the same format for development only.

## Builder

`build.sh all` and `build.sh sdk` run offline in the evaluator builder image (the runtime
image plus Go 1.22, Node.js 20, a C toolchain and kubectl 1.30; toolchains.lock.json).
Nothing may be downloaded during the build or at run time. Both builds run as an
unprivileged user on a read-only root filesystem, from a writable copy of the
submission. `build.sh all` may write only to that copy, `--out DIR`, `$HOME` and
`$TMPDIR`; `/tmp` is not writable there. It has 4 CPUs, 4 GiB of memory and 3600 s.
`build.sh sdk` has 2 CPUs, 2 GiB of memory and 900 s.

## Audit socket

`/run/rlpost/audit.sock` (audit.md) is owned by the evaluator. Only the immutable scripts
connect to it; the collector identifies each peer by its kernel credentials.
