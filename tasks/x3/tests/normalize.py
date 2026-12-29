"""Write the adapter result from the native check rows, however far the native grader came."""
import json
from pathlib import Path
import signal
import sys

from grading.matrix_config import check_rows, validate
from grading.performance import performance_metrics

sys.path.insert(0, str(Path(__file__).resolve().parent / "grading"))
sys.path.insert(0, str(Path(__file__).resolve().parent / "driver"))
from grading.prerequisites import proof

signal.signal(signal.SIGTERM, signal.SIG_IGN)  # a few seconds of work, within the supervisor's grace period
profile_file, out = map(Path, sys.argv[1:3])
profile = json.loads(profile_file.read_text())
validate(profile, json.loads((profile_file.parent / "grading/checks.json").read_bytes()))


def read(path, default):
    try:
        return json.loads((out / path).read_text())
    except (OSError, ValueError):
        return default


native = read('native/result.json', {})
# A grader that ended early leaves the rows it had finished.
rows = native.get('checks') or read('native/partial-results.json', [])
plan = read('native/plan.json', {})
envelope = read('native/evidence/evidence.json', {})
observed = [key for key, case in envelope.get('cases', {}).items() if case.get('status') == 'completed']
checks = check_rows(profile, plan, rows)
gates = [check['status'] for check in checks if check['gate']]
status = 'FAIL' if 'FAIL' in gates else 'PASS' if set(gates) == {'PASS'} else 'INCONCLUSIVE'
evidence = [path for path in (
    'grade.log', 'preflight.log', 'native.exit', 'runtime-lock.json', 'image-identities.json', 'reference-source.json',
    'native/evidence/evidence.json', 'native/evidence/runtime-export.json',
    *('native/' + name for name in ('result.json', 'partial-results.json', 'driver.stdout', 'driver.stderr', 'plan.json',
                                 'cli-observations.json')),
    *(f'native/sdk-observations-{seed}.json' for seed in profile['seeds']))
    if (out / path).is_file() and (out / path).stat().st_size]
extra = {}
if status == 'FAIL' and 'INCONCLUSIVE' in gates:
    verified = proof(out, profile, native, checks)
    if verified:
        extra['verified_failure'] = verified
        evidence.extend(path for path in verified['evidence'] if path not in evidence)
        status = 'INCONCLUSIVE'  # the form in which the supervisor accepts a verified failure
complete = 'INCONCLUSIVE' not in gates
(out / 'result.json').write_text(json.dumps(profile | extra | {
    'checks': checks, 'status': status, 'complete': complete, 'score_valid': complete,
    'performance_metrics': performance_metrics(profile, checks),
    'success': {'PASS': True, 'FAIL': False}.get(status), 'evidence': evidence, 'platform_cases': len(observed)
}, indent=2) + '\n')
raise SystemExit({'PASS': 0, 'FAIL': 1, 'INCONCLUSIVE': 2}[status])
