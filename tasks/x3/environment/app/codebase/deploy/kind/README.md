<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# kind manifests (skeleton)

`namespace.yaml` is the only complete manifest. `*.yaml.tmpl` are non-working skeletons
that show the fixed parts of the contract (node roles, evaluator hostPath mounts, the
immutable entry commands and the determinism environment). Everything else - Services,
controllers, buffer, persistence, Secrets, resources, probes, supervision - is missing
and is part of the task. task/interfaces/deploy.md is normative.
