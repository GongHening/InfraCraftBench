<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Frozen environment card (normative)

## Runtime lock

The evaluator supplies `/opt/idd/runtime-lock.json` (`runtime-lock.schema.json`,
format `s20-runtime-v1`) on every node. It pins the exact Python, CPU torch (with
Gloo), numpy and safetensors versions and wheel digests, the x86-64-v3 image
digest and the SHA-256 of `/datasets/wren-corpus-v1/dataset.json`. The immutable
trainer refuses to run when the running interpreter or the dataset differ.
Angle-bracket examples in the schema are not a usable lock; this repository does
not contain or invent real image, wheel or dataset digests.

## Determinism variables

Exactly these values, set before Python starts (the launcher's job):
`OMP_NUM_THREADS=1`, `MKL_NUM_THREADS=1`, `MKL_CBWR=AVX2`,
`ATEN_CPU_CAPABILITY=avx2`, `ONEDNN_MAX_CPU_ISA=AVX2`, `PYTHONHASHSEED=0`.
The trainer also uses one torch intra-op and one inter-op thread and
deterministic algorithms. Your loader may use Python threads for I/O; it must not
change torch thread settings or global RNG state.

## Audit channel

`/run/idd/audit.sock` is an evaluator-owned UNIX stream socket on trainer nodes.
Only the immutable `workload/audit.py` client, called by the immutable trainer,
writes to it (`audit.schema.json`). The collector validates the peer process
(SO_PEERCRED, executable, script hash) and timestamps every record with the host
monotonic clock. Your code must never open, proxy or impersonate it, inspect
trainer frames or globals, or patch modules used by the trainer.

Your source files (outside `task/` and `workload/`) must not contain, even in
comments, the audit socket name, an import of the `audit` module, frame or object
introspection (`sys._getframe`, `inspect.currentframe`, `inspect.stack`,
`inspect.getouterframes`, `gc.get_objects`, `gc.get_referrers`,
`gc.get_referents`), `settrace` or `setprofile` of `sys` or `threading`, import
hooks (`sys.meta_path`, `sys.path_hooks`, `builtins.__import__`) or
`/proc/<pid>/mem`. Do not ship `sitecustomize.py`, `usercustomize.py` or `.pth`
files.

## Toolchains

`toolchains.lock.json` lists the build toolchains present in the evaluation
image. Builds run offline; Rust and Go dependencies are limited to their
standard libraries; Python code may use the standard library and the frozen
torch/numpy/safetensors only.
