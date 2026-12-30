<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limitations

Tidewater, its incident and every number in `task/workload/` are synthetic and were written for this
benchmark. There was no Tidewater production system, no real incident, no imported trace and no
contributed post-mortem. The code is original; it is not derived from any open-source project, from
other InfraCraftBench tasks or from their reference solutions. No organization is described or endorsed.

Public, general engineering facts used as background (no text or code copied):

* Reed-Solomon codes over GF(2^8), systematic generator matrices built from a Cauchy matrix, and the
  MDS property of such constructions are textbook coding theory. The primitive polynomial
  x^8+x^4+x^3+x^2+1 (0x11D) is a common choice for byte-oriented RS codes; 0x11B is the AES field.
* CRC32C (Castagnoli) is the checksum used by iSCSI and many storage systems; its check value for
  `123456789` is 0xE3069283.
* Large blob stores commonly convert cold data from replication to erasure coding, and the hazards
  modelled here — reclaiming replicas before parity is durable, mixing stripe generations,
  correlated repair traffic after node loss, rack-unaware placement — are widely discussed failure
  modes of such migrations.

The starter is a compact synthetic system with deliberately planted defects.
Single-host grading runs fifteen containers and measures performance against
the reference on the same host.
