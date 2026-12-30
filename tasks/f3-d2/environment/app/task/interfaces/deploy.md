<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deployment and self-test entrypoints

`deploy.sh build` creates artifacts offline under the writable build workspace
`/opt/app` before deployment and finishes within 1800 s. Only files under `/opt/app`
carry over to deployment, where that tree is read-only. The submission and the build
output contain only regular files and directories; symbolic links and special files
are not accepted. `deploy.sh start` starts the runner and optional supervisor
without removing persistent data, also after a loss of power that nothing on the
node had time to react to. `status` writes one JSON object:
`{"ready":true,"api_url":"http://127.0.0.1:8080","runner_pid":123,"supervisor_pid":124}`.
The supervisor field may be null. `runner_pid` is the actual authoritative daemon,
not a dummy process. `api_url` is exactly `http://127.0.0.1:<port>`, without a path
or trailing slash. Within 120 s of invoking `start`, on an empty data volume or on
one with existing jobs, `status` must report `ready: true` with `api_url` and
`runner_pid`; a deployment that is not ready by then has failed. `stop` stops all
participant processes, exits 0 within 120 s, and is idempotent.
Return 0 only on success; false readiness uses nonzero status. The grader probes
`GET /healthz` and `GET /readyz` (200 JSON `{"ok":true}`) and process stability
for 30 seconds: every probe is answered within 10 s, and the runner and supervisor
processes stay the same. Status claims do not establish readiness.

The deployed CLI is `/opt/app/codebase/trainctl`; `TRAIN_API_URL` points to the
read-only API. State-changing CLI transport is your choice. The worker executable
is `/opt/infracraftbench/torch-venv/bin/python`, with arguments
`/opt/idd/train/train.py --job /data/jobs/<job_id>/job.json`. JSON is a YAML subset.
The job file must match the accepted configuration exactly. Set `PYTHONPATH` so
the worker can import your `idtrain` and the immutable workload modules; never
shadow `torch`, `numpy`, `safetensors`, or Python standard-library modules.

These rules apply to every source file of the submission outside `task/` and the
supplied workload, in any directory. No Python file is named `torch.py`, `numpy.py`,
`safetensors.py`, `socket.py`, `inspect.py`, or `gc.py`. No source file contains the
strings `/run/idd/audit.sock`, `/run/idd/fault.sock`, `sys._getframe`, or
`/proc/self/mem`, not even in a comment.

The worker environment supplies `IDTRAIN_JOB_ID`, `IDTRAIN_ATTEMPT_ID`,
`IDTRAIN_JOB_SPEC`, `IDD_DATA_DIR`, `IDD_CKPT_ROOT`, and `IDD_TMP_DIR`. A new,
nonempty attempt ID is required for every launched worker. The workload checks
the context against the configuration. Do not add arguments or environment knobs
that bypass workload/audit checks. Only the paths in the environment card are writable.

Your `selftest.sh` must exit nonzero on failure and must not print a passing
behavioral result based solely on static checks. Public source checks cover static
properties only. Implement behavioral checks as part of your solution.
The evaluator runs `/opt/app/selftest.sh` once in a deployed container after
`deploy.sh stop`: the platform is not running, `/data` keeps its state, `/opt/app` is
read-only, there is no network but loopback, and the limit is 300 s. It must exit 0
there.
