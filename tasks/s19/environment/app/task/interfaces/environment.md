<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Frozen numerical environment

Heron uses the same frozen CPU runtime and corpus assets as the InfraCraftBench F3
training tasks. Official execution requires x86-64-v3 (AVX2) Linux with cgroup v2.

## Runtime lock

`/opt/heron/runtime-lock.json` validates against `runtime-lock.schema.json`
(format `f3-runtime-v1`): exact Python, torch (CPU build with Gloo), numpy and
safetensors versions, wheel and image digests, the dataset manifest digest and the
CPU ISA. The interpreter `/opt/infracraftbench/torch-venv/bin/python` contains exactly
those wheels. This repository does not ship or download them; angle-bracket
values in examples are explanations, not a usable lock.

## Determinism

Stage processes must start with `OMP_NUM_THREADS=1`, `MKL_NUM_THREADS=1`,
`MKL_CBWR=AVX2`, `ATEN_CPU_CAPABILITY=avx2`, `ONEDNN_MAX_CPU_ISA=AVX2` and
`PYTHONHASHSEED=0` in their exec environment, and must call
`heron_workload.runtime.configure()` before building the stage. It verifies the
variables and the lock, sets one intra-op and one inter-op thread and enables
deterministic algorithms. Changing thread counts, ISA dispatch, dtypes, fused or
foreach kernels, or the reduction order changes results and is prohibited. The
evaluator's reference uses the same lock, environment and library.

## Corpus

`/datasets/corpus-v1` contains `manifest.json`, `train.bin`, `eval.bin` and
`tokenizer.json`. The manifest has `format: corpus-v1`, `vocab_size: 4096`,
`sequence_length: 128`, `train_tokens`, `eval_tokens` and `files` (lowercase
SHA-256 per file). Token files are little-endian uint16 IDs below 4096 (about 50
million training tokens). For sequence length L, sample i of a split is the token
interval [i(L+1), (i+1)(L+1)); its first L tokens are inputs and its last L tokens
are targets; an incomplete tail is ignored. `heron_workload.corpus.Corpus`
implements this mapping and verifies the checksums. No substitute data,
generated tokens or alternative tokenizer is permitted.

## Evaluator channels

`/run/heron/audit.sock` (see `audit.md`) and the evaluator's tracing, fault and
collection services are not participant interfaces. Participant code must not
read evaluator files, signal evaluator processes, inspect other processes'
memory, install tracing or profiling hooks into stage processes, or patch the
immutable library at run time.
