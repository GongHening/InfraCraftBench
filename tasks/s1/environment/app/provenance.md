<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limitations

This scenario and every incident number in its development fixture are synthetic.
There was no Harborstone production incident, no contributed firsthand incident,
no imported company trace, and no simulated Git history claimed as real history.
The service was independently written for this scenario rather than derived from
the benchmark's F1 reference implementation. No third-party source code is copied.

The following primary sources were actually inspected during authoring:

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

The intended released WL-S1-TRACE is an authorized conversion of an Alibaba block
storage trace. No such trace was present in the inspected repository. Accordingly
the checked-in `trace.csv` and generator are marked synthetic, deterministic
development fixtures. The production-sized replay is defined but has not been
executed. Dataset licensing, actual source-file hashes, conversion validation, and
representative-window selection must be supplied before claiming that provenance.

The benchmark's target 15k–30k LOC legacy history and three realism reviews are not
satisfied by this compact baseline. There are no fabricated reviewers, commits,
pass-to-fail experiments, calibration results, reference runs, seed-confidence
claims, or successful acceptance results. `1.0.0-dev` is authoring material, not a
released or validated benchmark. Expanding realism must add useful legacy behavior,
not padding. Authoring files are offered under the repository's applicable license;
the linked research retains its own copyright and is not redistributed here.
