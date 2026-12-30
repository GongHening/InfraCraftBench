<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and realism limits

Juniper, the incident timeline and the fault plans are synthetic.\n`task/workload/incident.csv` describes
qualitative synthetic incident stages and explicitly has no measured timings.

The primary sources are
[ByteCheckpoint, NSDI 2025](https://www.usenix.org/conference/nsdi25/presentation/wan-borui)
and [CheckFreq, FAST 2021](https://www.usenix.org/conference/fast21/presentation/mohan).
Borrowed concepts are multi-framework checkpoint I/O and resharding, separation
of snapshotting from persistence, and preserving data-loader state. No paper's
code, prose, results or production trace is reproduced as a Juniper observation.

The standalone legacy implementation was written for S3. It is not a modified
ladder reference platform. The immutable model, corpus reader, sampling algorithm,
safe-state codec, Gloo operations, audit client and independent replay are copied
from F3-D3. The S3 training script also applies padding.
The numerical workload remains the real 4096-vocabulary, four-layer GPT with
AdamW and stateful evaluation RNG; padding never replaces model compute.

The compact baseline has no independent realism or threshold calibration data.
The evaluator supplies `corpus-v1`, the tokenizer and the PyTorch CPU runtime.
Third-party papers retain their own copyrights.
