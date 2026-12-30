"""Static checks of the submission tree, run in an isolated tooling container."""
import json
from pathlib import Path
import sys

from outcomes import Failure
import staticscan


def main():
    submission = Path(sys.argv[1])
    requirements = json.loads(Path(staticscan.__file__).with_name("requirements.json").read_text())
    rows = []
    for check, verdict in (("DEP-001", lambda: staticscan.check_immutable_and_forbidden(submission)),
                           ("DEP-002", lambda: staticscan.check_status_claims(submission, requirements))):
        try:
            rows.append(dict(check=check, status="PASS", detail=verdict()))
        except Failure as error:
            rows.append(dict(check=check, status="FAIL", detail=str(error)))
        except Exception as error:
            rows.append(dict(check=check, status="INCONCLUSIVE", detail=repr(error)))
    print(json.dumps(rows))


if __name__ == "__main__":
    main()
