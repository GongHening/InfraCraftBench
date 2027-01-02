<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Frozen training environment and evaluator assets

Training ranks run on x86-64-v3 (AVX2) Linux with cgroup v2. The evaluator provisions on every training worker a
frozen Python runtime described by an `f3-runtime-v1` lock (`runtime-lock.schema.json`), mounted read-only with
the lock at `/opt/idd/runtime-lock.json`:

```json
{"format":"f3-runtime-v1","python_version":"<exact>","torch_version":"2.14.1+cpu","numpy_version":"<exact>",
 "safetensors_version":"<exact>","image_digest":"sha256:<64 hex>",
 "wheel_sha256":{"torch":"<64 hex>","numpy":"<64 hex>","safetensors":"<64 hex>"},
 "dataset_manifest_sha256":"<64 hex>","cpu_isa":"x86-64-v3"}
```

Angle brackets are placeholders: this repository contains no usable lock, image or corpus, and nothing may be
downloaded to replace them. The rank environment must contain exactly `OMP_NUM_THREADS=1`, `MKL_NUM_THREADS=1`,
`MKL_CBWR=AVX2`, `ATEN_CPU_CAPABILITY=avx2`, `ONEDNN_MAX_CPU_ISA=AVX2` and `PYTHONHASHSEED=0` before Python starts;
the workload refuses other values. One thread per rank; the real Gloo backend; no change of the reduction.

The corpus `corpus-v1` (evaluator asset, uploaded by the evaluator into your object store at the start of each
case with training under namespace `datasets`, prefix `corpus-v1/`) has `manifest.json`, `train.bin`, `eval.bin` and
`tokenizer.json`. The manifest has `format: corpus-v1`, `vocab_size: 4096`, `sequence_length: 128`,
`train_tokens`, `eval_tokens` and `files` (SHA-256 of the three other files). Token files are unsigned 16-bit
little-endian IDs; sample i is the 129-token interval starting at 129 i. Your platform downloads the four files
from its regional object store, verifies them against the manifest and mounts them read-only at
`/datasets/corpus-v1` on both ranks.

SimAccel daemons, their result services, sockets and release manifests, the witness, the WAN proxy, the OTLP
collectors and the audit collectors are evaluator services outside your Pods' CPU and memory limits. The evaluator
also provides the training runtime image digest and the container registry address in the inventory. Section 7 of
`deploy.md` describes how the platform and the ranks reach these services in graded runs.
