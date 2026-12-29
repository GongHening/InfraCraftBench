<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Frozen runtime, corpus and evaluator channels

Official runs use x86-64-v3 (AVX2) Linux with cgroup v2. The training
interpreter is `/opt/infracraftbench/torch-venv/bin/python` described by an
evaluator-owned `f3-runtime-v1` lock at `/opt/osprey/runtime-lock.json`
(`runtime-lock.schema.json`): the exact Python version, torch 2.6.0+cpu, numpy
2.2.6 and safetensors 0.5.3, the ID of the toolchain image the runtime was built
from (`base_image_id`), the SHA-256 of the corpus manifest and
`cpu_isa: x86-64-v3`. The interpreter, the lock and the corpus are installed at
the same paths in the work environment; none of them is part of this repository.
No other torch wheel, accelerator, extra compute thread or alternative kernel
library may be used for model math.

`/datasets/corpus-v1` holds `manifest.json` (`format: corpus-v1`, `vocab_size:
4096`, `sequence_length: 128`, `train_tokens`, `eval_tokens`, `files` with
SHA-256 of `train.bin`, `eval.bin`, `tokenizer.json`), little-endian u16 token
files and a tokenizer descriptor. Sample i is the 129-token range starting at
129*i. The corpus is synthetic and fixed: token IDs drawn uniformly from
0..4095 by a seeded generator, 8192 training samples (1,056,768 tokens) and 4096
evaluation samples (528,384 tokens). `tokenizer.json` only records
`format: generated-token-ids` and the vocabulary size; there is no text and no
BPE model. A valid job may run past one epoch of the training samples.

`/run/idd/audit.sock` is the evaluator's audit socket (workload.md). The
evaluator also observes processes, cgroup memory, file-system calls under
`/shared/osprey` and API responses from outside the nodes. Fault
injection (process kills, storage errors and delays, file corruption) is
performed externally and is never announced to the platform.

Python packages available to platform code inside rank processes are those of
the frozen interpreter (standard library, torch, numpy, safetensors). Platform
daemons may use Python 3 standard library, Go standard library and C++17 with
the C++ standard library and POSIX; no third-party downloads at build time.
