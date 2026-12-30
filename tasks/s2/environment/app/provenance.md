<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limitations

The failure mechanism is inspired by [Metastable Failures in the Wild, OSDI 2022](https://www.usenix.org/conference/osdi22/presentation/huang-lexiang)
and [Metastable Failures in Distributed Systems, HotOS 2021](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf).
These sources motivate the retry feedback loop; no organization's incident,
measurements, traffic, code or confidential experience is reproduced here.

The workload, incident, service and legacy ledger are synthetic. The codebase
has no multi-author history. The scenario specifies a
threefold burst for 120 seconds and a fourfold slowdown. These values describe
the workload and carry no claim of production measurements or independent
calibration.

Device and tokenizer interfaces originate in F2-D6 p000. The distributed files
match the F2-D2 interface bundle in this repository. The baseline uses its supported C transport and real weight
downloads; it is an independent service implementation, not an F2 ladder solution.
`task/interfaces/upstream.json` records exact source hashes. See `toolchains.lock.json` for the toolchain requirements.
