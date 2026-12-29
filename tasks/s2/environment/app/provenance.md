<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and unvalidated assumptions

The failure mechanism is inspired by [Metastable Failures in the Wild, OSDI 2022](https://www.usenix.org/conference/osdi22/presentation/huang-lexiang)
and [Metastable Failures in Distributed Systems, HotOS 2021](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf).
These sources motivate the retry feedback loop; no organization's incident,
measurements, traffic, code or confidential experience is reproduced here.

The workload, narrative and source are newly authored synthetic material. The
3x, 120-second burst and 4x slowdown come from InfraCraftBench's scenario design.
Claims such as a 25-minute outage in the design are motivating examples, not a
measured result of this code. This package does not pretend to have 15k–30k LOC,
a multi-author evolution history, validated pass-to-fail mutations, real trace
licensing, or expert realism reviews. Those are explicit release debts.

Device/tokenizer headers and interface cards are copied from the materialized
F2-D6 p000 task. The baseline uses its supported C transport and real weight
downloads; it is an independent service implementation, not an F2 ladder solution.
`task/interfaces/upstream.json` records exact source hashes. Toolchain versions
and runtime artifacts need image/digest freezing before release.
