<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limitations

This scenario and every incident number in its development fixture are synthetic.
There was no Harborstone production incident, no contributed firsthand incident,
no imported company trace, and no simulated Git history claimed as real history.
The service was independently written for this scenario rather than derived from
the benchmark's F1 reference implementation. No third-party source code is copied.

Primary sources for the scenario include

* [Huang et al., Gray Failure: The Achilles’ Heel of Cloud-Scale Systems,
  HotOS 2017](https://www.microsoft.com/en-us/research/publication/gray-failure-achilles-heel-cloud-scale-systems/).
  The borrowed concept is differential observability: a failure detector and the
  affected application can see different symptoms. No incident statistics or prose
  from that paper are reproduced as Harborstone observations.
* [Gunawi et al., Fail-Slow at Scale, FAST 2018](https://www.usenix.org/conference/fast18/presentation/gunawi).
  The source documents performance faults across hardware classes and a study of
  101 incident reports from 12 institutions. Only the existence and character of
  fail-slow hardware motivates this task; none of the synthetic timing values are
  estimates drawn from those reports.

The checked-in `trace.csv` and generator are deterministic synthetic fixtures.
WL-S1-TRACE models block storage activity. The files provide no measured
production trace or calibration data. The compact service models specific
failure modes and makes no claim of independent realism validation.

The repository license covers the task material. The linked research retains
its own copyright and is not redistributed here.
