# Self-test contract: selftest.sh          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F1-D4, variant p000.

Provide `selftest.sh` as your black-box test suite for a deployed system. The
single-host grader does not run it or report a mutation score. The harness
described here is for development. Check tool availability before running it.

## Invocation

```
./selftest.sh --endpoints FILE --out DIR [--time-limit SEC]
```

- `--endpoints FILE`: the endpoints file of the system under test (`deploy.md` Section 6). The system
  is freshly deployed and empty.
- `--out DIR`: an existing, empty, writable directory.
- `--time-limit SEC`: default 1800. The test harness may stop the process group at the deadline.
- The working directory is the repository root. Build outputs in `.idd-build/` are available.

## Environment

The tester environment provides bash, coreutils, curl, `python3` (standard library only) and the
public tools on `PATH`:

| Tool | Purpose |
|---|---|
| `idload` | open-loop KVP load generator; writes Jepsen-style histories and latency histograms |
| `idcheck` | consistency checkers (`idcheck linearizability --model kv-versioned`) |
| `idfault` | fault injection against the system under test only (this task: `idfault signal --service NAME --signal TERM`, `idfault kill`, `idfault powerloss`, `idfault diskfull`, `idfault eio`, and per node `--node NAME` for all of these, plus `idfault partition`, `idfault netem`, `idfault pause`, `idfault clock`, `idfault slowdisk`, `idfault nodedown` and `idfault heal`; `idfault --help` lists the bounds of Section 5 of the spec) |

The tester reaches only the addresses in the endpoints file. It cannot read the deployed artifacts,
the nodes' files or the node agents.

## Output

- Write JUnit XML to `DIR/junit.xml`. Each `<testcase>` needs a `classname` and a `name`; the pair
  `classname.name` must be unique and is the test ID you cite as evidence in `STATUS.yaml`
  (for example `selftest:proto.Hello.negotiates_v1` cites classname `proto.Hello`, name
  `negotiates_v1`).
- A test case with a `<failure>` or `<error>` child failed; one with `<skipped>` is ignored; any other
  test case passed.
- The exit code is ignored. If `junit.xml` is missing or unparsable, every test case counts as failed.
