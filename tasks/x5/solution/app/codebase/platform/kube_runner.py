# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Start a two-pod training attempt on the two regional training workers."""
from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import ssl
from urllib.error import HTTPError
from urllib.request import Request, urlopen

SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")


class KubeRunner:
    def __init__(self, jobs, config):
        self.jobs, self.config = jobs, config
        self.namespace = config["namespace"]
        self.image = config["training_image"]
        self.url = "https://" + os.environ["KUBERNETES_SERVICE_HOST"] + ":" + os.environ["KUBERNETES_SERVICE_PORT"]
        self.api = "/api/v1/namespaces/" + self.namespace
        self.context = ssl.create_default_context(cafile=str(SERVICE_ACCOUNT / "ca.crt"))
        self.workers = sorted(config["training_workers"])
        if len(self.workers) != 2:
            raise ValueError("two named training workers are required")

    def kube(self, resource, path="", method="GET", body=None, accepted=()):
        token = (SERVICE_ACCOUNT / "token").read_text().strip()
        headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
        request = Request(self.url + self.api + "/" + resource + path,
                          data=json.dumps(body).encode() if body is not None else None, headers=headers, method=method)
        try:
            with urlopen(request, context=self.context, timeout=5) as reply:
                return json.load(reply)
        except HTTPError as error:
            if error.code not in accepted:
                raise
            return None

    def create(self, resource, name, kind, labels, fields):
        meta = {"name": name, "namespace": self.namespace, "labels": labels}
        return self.kube(resource, method="POST",
                         body={"apiVersion": "v1", "kind": kind, "metadata": meta, **fields}, accepted=(409,))

    def pod(self, row, rank, unit, labels):
        worker = self.workers[rank]
        security = {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}}
        core_mounts = [{"name": "runtime", "mountPath": "/opt/idd/train", "subPath": "train", "readOnly": True},
                       {"name": "runtime", "mountPath": "/opt/idd/runtime-lock.json", "subPath": "runtime-lock.json",
                        "readOnly": True},
                       {"name": "participant", "mountPath": "/participant", "readOnly": True},
                       {"name": "work", "mountPath": "/work"},
                       {"name": "tmp", "mountPath": "/tmp"}]
        dataset = {"name": "dataset", "mountPath": "/datasets"}
        init = {"name": "prepare", "image": self.image, "imagePullPolicy": "IfNotPresent",
                "args": ["/participant/train_bootstrap.py"], "securityContext": security,
                "resources": {"limits": {"cpu": "500m", "memory": "512Mi"}},
                "volumeMounts": [*core_mounts, dataset, {"name": "attempt", "mountPath": "/attempt", "readOnly": True}]}
        required = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
                    "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0",
                    "PYTHONPATH": "/participant:/opt/idd/runtime/lib/python3.13/site-packages",
                    "RANK": str(rank), "WORLD_SIZE": "2", "MASTER_ADDR": unit, "MASTER_PORT": "29500",
                    "GLOO_SOCKET_IFNAME": "eth0",
                    "TWL_TRAIN_SPEC": "/work/control.json"}
        training = {"name": "rank", "image": self.image, "imagePullPolicy": "IfNotPresent",
                    "args": ["/opt/idd/train/train.py", "--job", "/work/job.json"],
                    "securityContext": security, "env": [{"name": k, "value": v} for k, v in required.items()],
                    "resources": {"limits": {"cpu": "1300m", "memory": "3Gi"}},
                    "volumeMounts": [*core_mounts, {**dataset, "readOnly": True},
                                     {"name": "audit", "mountPath": "/run/idd", "readOnly": True}]}
        pod = {"restartPolicy": "Never", "automountServiceAccountToken": False,
               "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001, "fsGroup": 10001,
                                   "seccompProfile": {"type": "RuntimeDefault"}},
               "nodeSelector": {"kubernetes.io/hostname": worker, "twl.dev/role": "training"},
               "initContainers": [init], "containers": [training],
               "volumes": [{"name": "runtime", "hostPath": {"path": "/opt/idd", "type": "Directory"}},
                           {"name": "audit", "hostPath": {"path": "/run/idd", "type": "Directory"}},
                           {"name": "participant", "configMap": {"name": "twl-train-code"}},
                           {"name": "work", "emptyDir": {}}, {"name": "dataset", "emptyDir": {}},
                           {"name": "tmp", "emptyDir": {}},
                           {"name": "attempt", "secret": {"secretName": unit}}]}
        return self.create("pods", unit + "-" + str(rank), "Pod", labels | {"twl.dev/rank": str(rank)}, {"spec": pod})

    def ensure(self, tenant, row):
        attempt = row["attempt_id"]
        unit = "twl-train-" + attempt[:20]
        labels = {"app.kubernetes.io/name": "twl-train", "twl.dev/attempt": attempt, "twl.dev/job": row["id"]}
        if self.kube("pods", "/" + unit + "-0", accepted=(404,)) and self.kube("pods", "/" + unit + "-1", accepted=(404,)):
            return
        control = {"job_id": row["id"], "attempt_id": attempt, "epoch": row["epoch"], "dataset": row["dataset"],
                   "resume": row["resumed_from"], "seed": row["seed"], "max_steps": row["max_steps"],
                   "interval_steps": row["interval_steps"], "keep_last": row["keep_last"],
                   "control_url": self.config["training_control_url"], "tenant_key": self.jobs.tenants[tenant],
                   "token": self.jobs.token(row["id"], attempt)}
        self.create("secrets", unit, "Secret", labels, {"type": "Opaque", "data": {
            "spec.json": base64.b64encode(json.dumps(control).encode()).decode()}})
        self.create("services", unit, "Service", labels, {"spec": {"selector": {
            "twl.dev/attempt": attempt, "twl.dev/rank": "0"}, "publishNotReadyAddresses": True,
            "ports": [{"port": 29500, "targetPort": 29500}]}})
        for rank in (0, 1):
            self.pod(row, rank, unit, labels)
