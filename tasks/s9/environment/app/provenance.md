<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limitations

Bramble, its incident, its numbers and its code are original and synthetic. There
was no Bramble production system, no real incident behind `task/spec.md` and no
imported telemetry; `task/workload/incident.csv` is an authored timeline. The
code was written for this benchmark task and does not derive from any other task's
reference solution or from a third-party project. No source code is copied.

Public, general engineering facts informed the scenario:

* Peer-assisted distribution of large immutable artifacts (BitTorrent-style
  swarming, P2P container-image and model distribution in large clusters) is a
  common answer to origin egress saturation during fleet-wide rollouts.
* Merkle trees over content-addressed chunks follow the shape of RFC 6962
  (Certificate Transparency): domain-separated leaf/interior hashing and the
  largest-power-of-two split. Only that construction is borrowed.
* Atomic publication by `rename(2)` after `fsync` of files and directories, and
  the fact that a mapping of an unlinked file stays valid while truncation of a
  mapped file raises SIGBUS, are standard POSIX behavior.
* Exponential backoff with jitter and retry budgets are widely documented client
  practices; the constants describe this synthetic workload.

The release layout mirrors the weight-directory and `MANIFEST.json` conventions of
the benchmark's SimAccel device simulator (canonical JSON, per-file SHA-256), but
this task does not use SimAccel and defines its own v2 chunk manifest.

Release sizes and synthetic link speeds are scaled to fit all roles on one host.
The thresholds and fault plans are uncalibrated. The repository license
applies to this material. No affiliation with any company or project
mentioned above is implied.
