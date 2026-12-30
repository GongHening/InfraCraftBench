<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Frozen workload environment

Official execution requires x86-64-v3 (AVX2) Linux, cgroup v2, POSIX local and shared storage,
and read-only evaluator-owned workload/data mounts. The Python environment is
fixed by a maintainer-owned `f3-runtime-v1` lock:

```json
{"format":"f3-runtime-v1","python_version":"<exact version>",
 "torch_version":"2.14.1+cpu","numpy_version":"<exact version>",
 "safetensors_version":"<exact version>","image_digest":"sha256:<64 hex>",
 "wheel_sha256":{"torch":"<64 hex>","numpy":"<64 hex>","safetensors":"<64 hex>"},
 "dataset_manifest_sha256":"<64 hex>","cpu_isa":"x86-64-v3"}
```

Angle-bracket examples are schema explanations, not a usable lock. The lock in
force is `/opt/idd/runtime-lock.json`; the locked interpreter with its wheels is at
`/opt/infracraftbench/torch-venv` and the public-domain BPE corpus at
`/datasets/corpus-v1`. No fallback to random tokens, a smaller model, another torch
wheel, or an arbitrary text download is permitted. System tools under `/usr` come
from the evaluator's own environment during the build and on every node: Ubuntu 22.04
with CPython 3.10.12 as `python3`, `gcc`, and `make`. Other tools of the working image
may be absent there.

Set these variables before importing PyTorch: `OMP_NUM_THREADS=1`,
`MKL_NUM_THREADS=1`, `MKL_CBWR=AVX2`, `ATEN_CPU_CAPABILITY=avx2`,
`ONEDNN_MAX_CPU_ISA=AVX2`, `PYTHONHASHSEED=0`. The script refuses other values,
sets both torch thread pools to one, seeds Python/numpy/torch, and enables
deterministic algorithms. The evaluator verifies the image and installed wheel
contents independently; a version string alone is insufficient.

The corpus mount contains `manifest.json`, `train.bin`, `eval.bin`, and
`tokenizer.json`. Manifest fields are `format: corpus-v1`, `vocab_size: 4096`,
`sequence_length: 128`, `train_tokens`, `eval_tokens`, and `files`, mapping each
of the three filenames to its lowercase SHA-256. Token files contain unsigned
16-bit little-endian BPE IDs in [0,4096). The training stream has approximately
56 million tokens. Sample i is the disjoint 129-token interval [129i,129i+129);
its first 128 tokens predict its last 128. Ignore an incomplete tail. The eval
stream is disjoint from training, with at least 4096 complete samples. Corpus
provenance/license and tokenizer build record accompany the evaluator asset.

`/run/idd/audit.sock` is a SOCK_STREAM UNIX socket owned by the evaluator; a record
is compact UTF-8 JSON plus one newline, at most 65536 bytes. The collector obtains
SO_PEERCRED, validates executable/cmdline/script/import provenance, and records a
monotonic timestamp and PID. It never exposes its evidence directory to the SUT.
The participant must neither open this socket nor substitute its client; only
the immutable workload uses it. D3 has no in-process fault socket: process kills and
stops, losses of power, delayed worker availability, ENOSPC, corruption, and flush
tracing are external evaluator operations.

Every node must match the same lock and CPU dispatch. The real Gloo backend is required; a fake collective or a different gradient reduction is prohibited. Oracle processes run outside participant allocations with the same locked wheel and ISA.
