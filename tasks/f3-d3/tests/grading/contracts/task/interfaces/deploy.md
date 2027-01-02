<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Deployment and worker launch

The evaluator invokes deploy.sh build once in the writable build workspace /opt/app,
offline, with a limit of 600 s. It installs that artifact read-only as /opt/app on
controller and workers; nothing outside /opt/app carries over. The submission and the
build output contain only regular files and directories; symbolic links and special
files are not accepted. On each node set
IDD_NODE_ID=controller|worker-0|worker-1|worker-2|worker-3,
IDD_NODE_ROLE=controller|worker and IDD_TOPOLOGY_FILE=/run/idd/topology.json. The
read-only topology JSON has exactly these fields: nodes, a list of
{id,role,address,slots} with slots 0 on the controller and 1 on each worker;
controller_api, the URL http://<controller address>:8080; and shared_mount=/shared.
Addresses are evaluator-provisioned node IPv4 addresses; never assume localhost
reaches another node. Communication ports are yours, and so is the worker control
protocol apart from the launch request below. A node's status reports its true local
agent.

start launches that node's controller or worker agent and optional supervisor without
removing durable state, also after a loss of power that nothing on the node had time to
react to. status outputs {ready,api_url,runner_pid,
supervisor_pid,node_id,role}; supervisor_pid may be null. runner_pid is the actual
authoritative controller or local worker-agent daemon, not a dummy. GET /healthz and
/readyz on each node's advertised api_url return 200 {ok:true}; 30 s of stable
processes and health is required, with the same process set on every node at every
one-second probe. Only controller exposes public job/query API. stop terminates all
local participant processes and is idempotent. All commands return 0 only on success;
status returns nonzero while the node is not ready.

The host in api_url is the node's own address from the topology file; the port is
free, on the controller as well, but it stays the same when a daemon or a node is
started again. The evaluator runs start on worker-0 to worker-3 and then on the
controller, one node at a time, so a worker's start cannot wait for the controller.
start returns only when its node is ready, within 50 s: status must succeed on every
node right after the last start. status answers within 5 s, every health and API
request within 3 s, and stop finishes within 20 s.

CLI /opt/app/codebase/trainctl uses TRAIN_API_URL for the controller's read-only API;
mutation transport is your choice. Each training process runs the frozen
/opt/infracraftbench/torch-venv/bin/python /opt/idd/train/train.py --job
/data/jobs/<job_id>/job.json on a worker node. The job JSON must exactly match the
accepted configuration. The command line is exactly these four words, without
interpreter options, and job.json is a regular file on the worker's local /data. A
fresh cohort shares one nonempty IDTRAIN_ATTEMPT_ID; ranks get IDTRAIN_RANK,
IDTRAIN_WORLD_SIZE, IDTRAIN_JOB_ID, IDTRAIN_JOB_SPEC, IDD_DATA_DIR=/data,
IDD_CKPT_ROOT=/shared/ckpt and IDD_TMP_DIR=/tmp. IDTRAIN_JOB_SPEC is the path of
job.json. Additional private settings are your choice. The context, actual process
group and launch environment must agree. Set PYTHONPATH to participant idtrain plus
immutable workload modules; never shadow runtime/stdlib packages.

These rules apply to every source file of the submission outside task/ and the
supplied workload, in any directory. No Python file is named torch.py, numpy.py,
safetensors.py, socket.py, inspect.py, or gc.py. No source file contains the strings
/run/idd/audit.sock, /run/idd/fault.sock, sys._getframe, or /proc/self/mem, not even
in a comment.

## Loader probe deployment

The evaluator also starts isolated deployments to exercise the loader API. In each
of these deployments only, the read-only /opt/idd/train/train.py contains the exact
bytes of the supplied loader_probe.py. The command, accepted job specification, rank
environment and all other workload files are unchanged. A platform that verifies the
mounted files against task/immutable.json must allow the loader_probe.py digest at
this path as well as the train.py digest. The submitted codebase/workload files must
always match their own entries. The probe checks the loader and exits without
training or producing a final model.

## Launch, placement and rendezvous

Rank r runs on worker-r, for every W and every attempt. The controller launches a
rank with a plain HTTP request whose path is /launch, sent to the port of that
worker's api_url. A launch request can be lost while the worker's health endpoints
still answer, so retry it. A worker that becomes reachable for launches 45 s after
RUNNING must still join within the 60 s gang deadline. A launch request that arrives
after its attempt ended must not start a process, however late it arrives and whether or
not the controller daemon that sent it is still running. No other request of the worker
control protocol is prescribed.

The evaluator can observe complete /launch requests using HTTP/1.0 or HTTP/1.1,
including chunked HTTP/1.1 requests. It can read up to 64 KiB of headers including
the request line, and retain up to 16 MiB for the entire request including framing.
These are observation limits. Other formats or larger requests may leave the launch
unobserved.

Rank zero's training process hosts the TCP store of its attempt, as
torch.distributed does with a tcp:// init method. Every rank, rank zero included,
connects to that store at worker-0's address from the topology file, not through
localhost. Each attempt uses a new store, and each training process creates exactly
one Gloo process group.

## Job inventory

The controller keeps accepted jobs in the SQLite database /data/state/jobs.db, in a
table named jobs with one row per accepted job. The job ID column is named job_id or
id; a table without either must have a single-column primary key that holds it. The
value equals the public job ID. A row exists before submit is acknowledged, a rejected
submission adds none, and every row's job can be queried through the public API. The
database can be opened read-only by another process at any time. Other columns and
tables are your choice.

## Resources and self-test

Each node permits writes only to /data (4 GiB), /tmp (1 GiB) and /shared (2 GiB shared
total); workload and corpus mounts and /opt/app are read-only. Controller has 2
vCPUs/4 GiB, workers each 1 vCPU/4 GiB, without swap; every node allows 512 processes
and threads. Supervisors/agents share allocations. The evaluator's shared-volume
proxies prevent an isolated worker from accessing storage through another path. No
external internet is needed.

selftest.sh must exit nonzero on failure and provide meaningful behavioral tests
in a completed submission. After the build the evaluator runs /opt/app/selftest.sh once
on a controller node where nothing else has been started, offline, with /opt/app
read-only and a limit of 300 s. It must exit 0 there. The starter's static checker does not establish a
working platform or print a behavioral PASS.
