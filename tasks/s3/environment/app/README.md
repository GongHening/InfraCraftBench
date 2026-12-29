<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper distributed training checkpoints

Juniper trains a GPT with PyTorch and Gloo on four CPU processes. A Go controller starts and supervises jobs, a C++ agent forwards state held in shared memory, and an I/O service writes snapshots to the shared volume and the BlobStore. The starting implementation writes the whole state synchronously. An interrupted write leaves a directory behind, and the recovery logic may mistake it for a valid checkpoint.

Start with the [task description](task/spec.md), the [requirement list](task/requirements.json) and the [scoring rules](SCORING.md). When a checkpoint manifest has been sent but the client received no acknowledgment, you have to determine whether the remote write took effect. The two recovery paths are described in the [checkpoint protocol](task/interfaces/checkpoint.md), and acquiring and validating write epochs in the [BlobStore interface](task/interfaces/io.md). The [single-host grading protocol](task/interfaces/single-host.md) specifies the scaling of the input parameters, the device notifications, and read protection during recovery.

The platform code is in `codebase/`. Leave the files in `codebase/workload/` and `task/` in place. Build offline with `deploy.sh build`, and run `deploy.sh start|status|stop` for each node in the cluster that the grader side provides. `selftest.sh` contains unit tests and integration checks that need the cluster.

This task is a synthetic scenario. The scale of the original implementation and the sources of the corpus and the runtime are described in [provenance.md](provenance.md). This version has had no build, training or performance calibration.
