<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deployment skeleton

- `config/quarry-config.default.json`: the defaults of every configuration key
  (`task/interfaces/config.schema.json`). The graded configuration differs in several values;
  services must use the supplied document, never these defaults.
- `inventory.example.json`, `endpoints.example.json`: shapes of the evaluator's inventory and of
  the endpoints file that `deploy.sh up` must write. Addresses and names are examples; credentials
  are never in the inventory (they are Kubernetes Secrets in the namespace).
- `kind/gateway.example.yaml`: an illustrative Deployment showing the required labels, resource
  limits, probes and allowed host paths. It is not applied by anything and does not run.

`deploy.sh` currently exits 2 for every lifecycle command. Implement build, up, status, down,
upgrade, rollback and ledger-export as `task/interfaces/deploy.md` describes; on the kind target
the operator creates the cluster, namespace, Secrets and StorageClass and loads your image archives.
Single-host grading starts the containers itself (`task/interfaces/deploy.md` section 8).
