<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and realism limits

Juniper, its incident narrative and its fault plans are synthetic benchmark
authoring. The task does not claim a contributed incident, company logs, measured
90 s stalls, a validated historical 85% goodput, simulated commits or calibration.
The original design's 10 min / 90 s incident numbers are motivational examples,
not observations shipped with this task. `task/workload/incident.csv` describes
qualitative synthetic incident stages and explicitly has no measured timings.

The primary sources inspected during authoring were
[ByteCheckpoint, NSDI 2025](https://www.usenix.org/conference/nsdi25/presentation/wan-borui)
and [CheckFreq, FAST 2021](https://www.usenix.org/conference/fast21/presentation/mohan).
Borrowed concepts are multi-framework checkpoint I/O and resharding, separation
of snapshotting from persistence, and preserving data-loader state. No paper's
code, prose, results or production trace is reproduced as a Juniper observation.

The standalone legacy implementation was written for S3. It is not a modified
ladder reference platform. The immutable model, corpus reader, sampling algorithm,
safe-state codec, Gloo operations, audit client and independent replay are copied
from the completed F3-D3 authoring, with S3 padding added to its training script.
The numerical workload remains the real 4096-vocabulary, four-layer GPT with
AdamW and stateful evaluation RNG; padding never replaces model compute.

This compact baseline does not meet the 15k–30k LOC legacy target. Expert blind
review, distributional realism comparison, family-fingerprint review, independent
author review, mutation pass-to-fail experiments, runtime correctness, dependency
packaging, reference-platform certification and threshold calibration remain
unexecuted. No pass-to-pass status is claimed without running the old tests.
The reviewed licensed `corpus-v1`, tokenizer and exact torch CPU wheel/image
digests must be supplied by evaluator provisioning; no toy corpus or invented
digest is checked in. Third-party papers retain their own copyrights.
