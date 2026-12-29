# Quickstart

This guide takes one task, S14, from a clone to a graded submission. Set up the host with the
[installation guide](installation.md) first. S14 needs at least 12 available logical CPUs with x86-64-v3 support, 12 GiB of
free memory and 5 GiB of disk.

Run every command from the repository root.

## 1. Check that your setup is correct

Grade the reference solution before you grade an agent. If the reference does not pass, fix the host first.

```bash
export CB_DOCKER='sudo -n docker'      # or CB_DOCKER=docker if your account needs no sudo
image=$(awk -F'"' '/^image[[:space:]]*=/ {print $2; exit}' tasks/s14/task.toml)
tasks/s14/tests/test.sh --image "$image" --pull-only
tasks/s14/tests/test.sh --image "$image" --out /var/tmp/cb/s14-reference
```

The registered reference run of S14 took about 12 minutes. Exit code 0 and `"status": "PASS"` in
`/var/tmp/cb/s14-reference/result.json` mean that the host is ready. `partial_score` is `null` here, because a reference run is
not a submission.

`--out` must always name a directory that does not exist yet.

## 2. Build the agent's environment

The agent works in the image built from `environment/`. Use that directory alone as the build context, so that no grading
material can reach the image:

```bash
$CB_DOCKER build -t icb-agent-s14 tasks/s14/environment
$CB_DOCKER run -d --name icb-s14 icb-agent-s14 sleep infinity
```

## 3. Run your agent

Give the agent the text of [`tasks/s14/instruction.md`](../tasks/s14/instruction.md) and let it work in `/app` inside the
container. InfraCraftBench does not include an agent runner: use the one you already have, and make it enforce the time and
token budgets in `task.toml`.

> [!IMPORTANT]
> Do not mount this repository into the agent's container. `tests/`, `solution/` and the task's `README.md` contain the
> grader, the reference solution and a list of the planted defects.
>
> The container started above has normal internet access, and the graders and solutions are public. For an evaluation, attach it to a
> network that reaches only what the agent needs, such as the model endpoint.

## 4. Collect the submission

A submission is the content of the agent's working directory:

```bash
sudo install -d -o "$USER" /srv/cb-inputs
$CB_DOCKER cp icb-s14:/app /srv/cb-inputs/my-s14
sudo chown -R "$(id -u):$(id -g)" /srv/cb-inputs/my-s14
```

The account that runs the grader must be able to read every file, otherwise all checks fail.

Keep submissions outside `/tmp`, `/var/tmp` and the parent of the output directory. The grader shares those directories with
the host in both directions, while a submission elsewhere is mounted read-only.

## 5. Grade it

```bash
tasks/s14/tests/test.sh --image "$image" --submission /srv/cb-inputs/my-s14 --out /var/tmp/cb/results/s14
```

| Exit code | Meaning |
| --- | --- |
| 0 | PASS: every scored item passed |
| 1 | FAIL: graded, and at least one scored item failed. `result.json` has the partial score |
| 2 | Not graded, for example because the host lacks something. There is no score |

## 6. Read the result

```bash
python3 - /var/tmp/cb/results/s14/result.json <<'PY'
import json, sys
result = json.load(open(sys.argv[1]))
print(result["status"], result["score"])
for test in result["tests"]:
    if test["status"] == "FAIL":
        print("FAIL", test["id"], test["weight"])
PY
grader/summarize --ranking weighted-v2 /var/tmp/cb/results/*
```

`score` is the share of the task's 100 points that the submission earned. `summarize` checks the receipts, recomputes the
verdicts and adds the ranking score.

## Next steps

- [Evaluation](evaluation.md) covers all 25 tasks, reruns, cleanup and reporting.
- [Tasks](tasks.md) helps you choose tasks that fit your host and budget.
- [Scoring](scoring.md) explains where every point comes from.
