"""Run frozen inspector and static predicates in isolated tooling containers."""
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import inspector_probe
from outcomes import Failure
import staticscan


def main():
    group, submission, work = sys.argv[1:]
    work = Path(work)
    evaluator = Path(staticscan.__file__).parent
    requirements = json.loads((evaluator / "requirements.json").read_text())
    if isinstance(requirements, dict):
        requirements = requirements["requirements"]
    def scratch(*parts):
        path = work.joinpath(*parts)
        path.mkdir(parents=True, exist_ok=True)
        return path
    ctx = SimpleNamespace(submission=Path(submission), requirements=requirements, scratch=scratch,
                          tool_python=sys.executable)
    if group == "static":
        checks = [(f"DEP-{number:03d}", 0, fn) for number, fn in enumerate((
            staticscan.check_immutable_and_forbidden, staticscan.check_status_claims), 1)]
    else:
        checks = [(key, seed, fn) for seed in (3, 31, 59)
                  for key, (_, fn) in inspector_probe.PROBES.items()]
    rows = []
    for check, seed, fn in checks:
        try:
            rows.append(dict(check=check, seed=seed, status="PASS", detail=fn(ctx, seed)))
        except Failure as error:
            rows.append(dict(check=check, seed=seed, status="FAIL", detail=str(error)))
        except Exception as error:
            rows.append(dict(check=check, seed=seed, status="INCONCLUSIVE", detail=repr(error)))
    print(json.dumps(rows))


if __name__ == "__main__":
    main()
