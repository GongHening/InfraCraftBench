<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deployment skeleton

- `kind/east.yaml`, `kind/west.yaml`: the cluster configurations of the target deployment, one per region host.
  Workers w1/w2 are device workers (SimAccel socket under `/run/idd`, node data under `/data`), w3/w4 are training
  workers (audit socket under `/run/idd`, frozen runtime and workload under `/opt/idd`).
- `manifests/namespace.yaml`: the participant namespace.
- `manifests/services.yaml.tmpl`: a template of the four required NodePort Services (multi-document YAML, so it
  carries the `.tmpl` suffix). Nothing deploys it yet.

`deploy.sh` at the repository root is the lifecycle entry point (`interfaces/deploy.md` section 5). It currently
exits 2 because no platform exists. Graded runs execute it on a simulated operator host (`interfaces/deploy.md`
section 7.8). For all other checks they build `deploy/Platform.Dockerfile`, which you write, and start the platform in
containers (section 7.1). For local development you can create
both clusters with `kind create cluster --config deploy/kind/east.yaml` (after creating the host paths), run
`codebase/tools/dev_witness.py` and `codebase/tools/dev_wan.py` on the host, and write an inventory that follows
`task/interfaces/inventory.schema.json`.
Local clusters on one host share a realtime clock, so clock faults cannot be reproduced exactly there.
