<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deployment

`deploy.sh` runs `platform/deploy.py`, which places every instance on its worker and replaces instances
one at a time. It takes everything from the inventory:

- `config/quarry-config.default.json`: the defaults of every configuration key
  (`task/interfaces/config.schema.json`), for reference. The services use only the document in the
  inventory.
- `inventory.example.json`, `endpoints.example.json`: shapes of the inventory and of the endpoints
  file that `deploy.sh up` writes. Addresses and names are examples. Credentials are Kubernetes
  Secrets in the namespace and never in the inventory.
- `kind/gateway.example.yaml`: an illustrative Deployment. `deploy.py` generates the real objects.

`./deploy.sh up --inventory FILE --out FILE` also needs the images of `./build.sh`, loaded into the
cluster. Single-host grading starts the containers itself (`task/interfaces/deploy.md` section 8).
