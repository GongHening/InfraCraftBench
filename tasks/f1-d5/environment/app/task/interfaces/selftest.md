<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F1-D5, variant p000.

`selftest.sh` is your own black-box test suite and a required deliverable. Use it to check your
submission; its test IDs are the evidence you cite in `STATUS.yaml`. The grader does not run it, and
its results neither earn credit nor decide whether a check passes. The deployment check only
requires that the file exists and is executable.

## Invocation

```
./selftest.sh --endpoints FILE --out DIR [--time-limit SEC]
```

- `--endpoints FILE`: the endpoints file of the system under test, as written by `deploy.sh up`
  (`deploy.md`). Assume a freshly deployed, empty system.
- `--out DIR`: an existing, empty, writable directory.
- `--time-limit SEC`: default 1800. The suite finishes within this time.
- The working directory is the repository root. Build outputs in `.idd-build/` are available.

The suite needs only bash, coreutils, curl and `python3` (standard library). It reaches the system
only through the addresses in the endpoints file and does not read the nodes' files or call the node
agents.

## Output

- Write JUnit XML to `DIR/junit.xml`. Each `<testcase>` needs a `classname` and a `name`; the pair
  `classname.name` must be unique and is the test ID you cite as evidence in `STATUS.yaml`
  (for example `selftest:proto.Hello.negotiates_v1` cites classname `proto.Hello`, name
  `negotiates_v1`).
- A test case with a `<failure>` or `<error>` child failed; one with `<skipped>` is ignored; any other
  test case passed.
