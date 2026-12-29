# Self-test contract: selftest.sh          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Interface card for task F2-D4, variant p000.

Provide `selftest.sh` as your black-box test suite for a deployed system. It is a required deliverable
for local testing; the grader does not run it.

## Invocation

```
./selftest.sh --endpoints FILE --out DIR [--time-limit SEC]
```

- `--endpoints FILE`: the endpoints file of the system under test (`deploy.md` Section 6). The system
  is freshly deployed, ready and idle, and every device of it has the model loaded and holds no sequence.
- `--out DIR`: an existing, empty, writable directory.
- `--time-limit SEC`: default 1800. The caller may stop the process group at the deadline.
- The working directory is the repository root. Build outputs in `.idd-build/` are available.

## Environment

The script may rely on bash, coreutils, curl and `python3` (standard library only), all of which the
starter has. The starter has no load generator, response checker, fault injector, oracle or simulated
device (`task/spec.md` Section 11): test tools that your script needs beyond the list above belong in
your repository.

- The script reaches the system under test only through the addresses in the endpoints file. It does not
  depend on the deployed artifacts, the nodes' files, the node agents or the device's accounting, so it
  sees blocks, sequences and cache hits only through `/admin/v1/kv` and the metrics of your server
  (`observability.md`).
- The script needs an API key. The dev keys are in `task/tenants.yaml`; a deployment with other keys has
  them in `config.tenants` of its inventory (`tenancy.md` Section 1).
- To compare outputs you need the salt of the device under test. The public dev salt and the definition
  of the device's function are in `interfaces/simaccel.md` Section 14, `interfaces/simaccel_core.h` and
  `interfaces/sac_pow.c`; `interfaces/vectors/` holds test vectors for the dev salt.
- Test cases that need something that is not available, for example a fault injector, report `<skipped>`.

## Output

- Write JUnit XML to `DIR/junit.xml`. Each `<testcase>` needs a `classname` and a `name`; the pair
  `classname.name` must be unique and is the test ID you cite as evidence in `STATUS.yaml`
  (for example `selftest:stream.Events.role_first` cites classname `stream.Events`, name
  `role_first`).
- A test case with a `<failure>` or `<error>` child failed; one with `<skipped>` is ignored; any other
  test case passed.
- The exit code is ignored. If `junit.xml` is missing or unparsable, every test case counts as failed.
