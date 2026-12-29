<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Evaluator services: local copies

`objstore/server.py` and `rewardsvc/server.py` are the programs the evaluator runs, in
its own namespace and with its own logs, for every graded case (task/interfaces/objstore.md,
task/interfaces/reward.md). Use these copies for local development only. Do not deploy
them as part of your platform and do not rely on behavior that the cards do not state:
the evaluator may run them with injected faults, latency and restarts of its choosing.

```sh
python3 objstore/server.py --listen 127.0.0.1:9000 --data /tmp/ostore \
  --credentials ostore-creds.json --log /tmp/ostore.log --admin-token-file admin.txt
python3 rewardsvc/server.py --listen 127.0.0.1:9100 --dataset /tmp/rlprompts-dev \
  --credentials reward-creds.json --log /tmp/reward.log --admin-token-file admin.txt
```

Credential files: `{"tokens": {"<token>": {"principal": "orchid", "buckets": ["rlpost-orchid"]}}}`
for the object store and `{"tokens": {"<token>": {"tenant": "orchid"}}}` for the reward
service. `POST /admin/v1/faults` with `{"rules": [...]}` installs local fault rules (see the
`Faults` classes).
