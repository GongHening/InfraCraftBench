# Public tests

`./run.sh --endpoints FILE` runs these checks against a deployed system and prints one line per test.
They are a small subset of what the grader checks; passing them says little about the hidden tests,
and every public test has a hidden counterpart with different inputs. When the endpoints file lists
several nodes (a replicated service), the tests resend operations answered with NOT_LEADER to the
leader, and PUB-003 records a history of session clients (`idload cluster-history`) and checks it with
the `kv-session` model.

| ID | What it checks |
|---|---|
| PUB-001 | The byte-level examples of `interfaces/kvp.md` (also in `vectors.json`) |
| PUB-002 | Basic versioning: PUT, PUT, DELETE, GET |
| PUB-003 | A short concurrent history checked for linearizability with `idcheck` (skipped without the tools) |
| PUB-004 | The metrics endpoint exposes the required metric names |

`kvp.py` is a small client for the protocol, generated from the same `kvp.json` you have. You may use
it in your own tests. `example-fault-plan.yaml` only shows the format of a fault plan; it is not one
of the plans the grader uses.
