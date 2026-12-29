<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# F3-D3 starter

This is the participant repository for a multi-node data-parallel CPU training platform.
Start with `task/spec.md` and `task/interfaces/`. All participant prose is English.

`codebase/workload/` contains a real four-layer GPT/Gloo training loop, canonical data
sharding, an all-rank safe tensor checkpoint codec, and the benchmark audit client. These
files are immutable. The platform and `idtrain.py` are deliberately unimplemented;
the HTTP client is a convenience library, not a runner. You may implement platform
processes in any language; the script-facing Python interface remains required.

`./selftest.sh` performs a static contract check and then exits 2 to state that
behavioral self-tests remain to be implemented. Replace that entrypoint with your
own meaningful tests. `./deploy.sh` accepts `build`, `start`, `status`, and `stop`
and currently exits 2. `codebase/trainctl` is also an explicit missing entrypoint.

The working image provides the frozen interpreter with the locked CPU wheels, the
tokenized `corpus-v1` dataset, and the runtime lock at the paths given in
`task/interfaces/environment.md` and `deploy.md`. Grading mounts the same files at
the same paths on every node. Nothing has to be downloaded.
