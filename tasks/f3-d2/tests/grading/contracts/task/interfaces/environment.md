<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Frozen workload environment

Official execution requires x86-64-v3 (AVX2) Linux, cgroup v2, POSIX local storage,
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
force is `/opt/idd/runtime-lock.json`; the execution image also holds the locked
wheels and the public-domain BPE corpus. No fallback to random tokens,
a smaller model, another torch wheel, or an arbitrary text download is permitted.

Set these variables before importing PyTorch: `OMP_NUM_THREADS=1`,
`MKL_NUM_THREADS=1`, `MKL_CBWR=AVX2`, `ATEN_CPU_CAPABILITY=avx2`,
`ONEDNN_MAX_CPU_ISA=AVX2`, `PYTHONHASHSEED=0`. The script refuses other values,
sets both torch thread pools to one, seeds Python/numpy/torch, and enables
deterministic algorithms.

Before grading, the evaluator checks x86-64-v3 support and compares the corpus
manifest digest with the lock. Either check failing stops the run. It also records
the digest of each wheel whose files match the installed distribution. The grader
compares those digests with the lock when judging checkpoints and training
trajectories. If the digests differ, the grader lacks the evidence required to
pass the affected checks. Other checks can still earn credit.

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
the immutable workload uses it. D2 has no in-process fault socket: process kills,
losses of power, ENOSPC, corruption, and flush tracing are external evaluator
operations.
