"""The rehearsal of build.sh, selftest.sh and deploy.sh, run with a small deployment that follows the contract."""
import base64
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "native")]

import common
import operator_host
import operator_rehearsal
import regional

BUILD = """#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"; mkdir -p .twl-build/images
docker build --network=none --build-arg PLATFORM_BASE="$TWL_PLATFORM_BASE_IMAGE" -f Dockerfile -t mini:1 .
docker save -o .twl-build/images/mini.tar mini:1
sum=$(sha256sum .twl-build/images/mini.tar | cut -d' ' -f1)
echo "{\\"images\\":[{\\"name\\":\\"mini:1\\",\\"file\\":\\"mini.tar\\",\\"sha256\\":\\"$sum\\"}]}" > .twl-build/images/manifest.json
"""
SELFTEST = """#!/usr/bin/env bash
mkdir -p "$2"; echo '<testsuite><testcase name="a"/></testsuite>' > "$2/junit.xml"
"""
DEPLOY = r'''#!/usr/bin/env python3
import json, os, subprocess, sys, time, urllib.request
argv = sys.argv[1:]
inv = json.load(open(argv[argv.index("--inventory") + 1]))
def kubectl(region, *words, data=None):
    row = inv["regions"][region]
    return subprocess.run(["kubectl", "--kubeconfig", row["kubeconfig"], "--context", row["context"], "-n", "twl-sut", *words],
                          input=data, check=True, text=True, stdout=subprocess.PIPE).stdout
def url(region, port):
    return inv["regions"][region]["client_base"].replace("30080", str(port))
def up(region):
    name = "twl-" + region
    subprocess.run(["docker", "load", "-i", ".twl-build/images/mini.tar"], check=True, stdout=subprocess.DEVNULL)
    subprocess.run(["kind", "load", "docker-image", "mini:1", "--name", name], check=True)
    labels = {"app": "mini"}
    items = [
      {"kind": "Secret", "metadata": {"name": "keys"}, "stringData": {"keys": json.dumps(inv["credentials"])}},
      {"kind": "PersistentVolumeClaim", "metadata": {"name": "data"}, "spec": {"storageClassName": "idd-fault"}},
      {"kind": "Deployment", "metadata": {"name": "mini"}, "spec": {"replicas": 1, "selector": {"matchLabels": labels},
        "template": {"metadata": {"labels": labels, "annotations": {"format": str(inv["regions"][region]["geo_format_max"])}},
          "spec": {"nodeSelector": {"twl.dev/role": "device"},
          "containers": [{"name": "mini", "image": "mini:1", "resources": {"limits": {"cpu": "1", "memory": "1Gi"}}}],
          "volumes": [{"name": "k", "secret": {"secretName": "keys"}},
                      {"name": "d", "persistentVolumeClaim": {"claimName": "data"}}]}}}}]
    items += [{"kind": "Service", "metadata": {"name": f"s{p}"}, "spec": {"type": "NodePort", "selector": labels,
               "ports": [{"port": p, "nodePort": p}]}} for p in range(30080, 30084)]
    kubectl(region, "apply", "-f", "-", data=json.dumps({"kind": "List", "items": items}))
    kubectl(region, "rollout", "status", "deployment/mini", "--timeout=60s")
if argv[0] == "up":
    for region in ("east", "west"):
        up(region)
    json.dump({"format": "twl-endpoints-v1", "regions": {r: {n: [url(r, p)] for n, p in
              (("api", 30080), ("admin", 30081), ("metrics", 30082), ("replication", 30083))} for r in ("east", "west")}},
              open(os.environ["TWL_ENDPOINTS_OUT"], "w"))
elif argv[0] == "upgrade":
    up(argv[argv.index("--region") + 1])
elif argv[0] == "down":
    for region in ("east", "west"):
        kubectl(region, "delete", "deployment,service,secret,pvc", "--all")
else:
    regions = {}
    for r in ("east", "west"):
        pods = json.loads(kubectl(r, "get", "pods", "-o", "json"))["items"]
        node = pods[0]["spec"]["nodeName"]
        regions[r] = {"ready": True, "geo_format_max": inv["regions"][r]["geo_format_max"],
                      "pods": [{"name": p["metadata"]["name"], "node": p["spec"]["nodeName"], "ready": True} for p in pods],
                      "pvcs": [{"name": "data", "node": node, "storage_class": "idd-fault"}]}
    print(json.dumps({"format": "twl-deploy-status-v1", "ready": True, "version": "1", "regions": regions}))
'''


class RehearsalTests(unittest.TestCase):
    def setUp(self):
        ready = patch.object(operator_host, "READY_AFTER_S", .05)
        ready.start()
        self.addCleanup(ready.stop)

    def rehearse(self, deploy=DEPLOY, build=BUILD, selftest=SELFTEST):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        tree = root / "submission"
        tree.mkdir()
        (tree / "Dockerfile").write_text("ARG PLATFORM_BASE\nFROM ${PLATFORM_BASE}\n")
        (tree / "build.sh").write_text(build)
        (tree / "selftest.sh").write_text(selftest)
        (tree / "deploy.py").write_text(deploy)
        (tree / "deploy.sh").write_text('exec python3 -B "$(dirname "$0")/deploy.py" "$@"\n')
        saved = []
        result = operator_rehearsal.Rehearsal(tree, root / "operator", common.scrubbed_environment(root / "env"),
                                              saved.append).run()
        self.assertEqual(json.loads(json.dumps(saved[-1])), json.loads(json.dumps(result)))
        self.assertEqual(set(result), set(regional.SCRIPT_CHECKS))
        return result

    def outcome(self, *arguments, **options):
        return {check: row["status"] for check, row in self.rehearse(*arguments, **options).items()}

    def test_a_deployment_that_follows_the_contract_passes(self):
        result = self.rehearse()
        self.assertEqual({row["status"] for row in result.values()}, {"PASS"}, json.dumps(result, indent=1))

    def test_scripts_that_only_exit_2_fail(self):
        self.assertEqual(self.outcome("raise SystemExit(2)\n", selftest="exit 2\n"),
                         {"X5-BLD-001": "FAIL", "X5-DEP-001": "FAIL", "X5-DEP-002": "INCONCLUSIVE",
                          "X5-VER-001": "INCONCLUSIVE"})
        self.assertEqual(self.outcome(build="exit 2\n")["X5-DEP-001"], "FAIL")

    def test_a_self_test_report_with_a_failure_or_without_tests_fails(self):
        for body in ('<testsuite><testcase name="a"><failure/></testcase></testsuite>', "<testsuite/>", "text"):
            script = f"mkdir -p \"$2\"; echo '{body}' > \"$2/junit.xml\"\n"
            self.assertEqual(self.outcome("raise SystemExit(2)\n", selftest=script)["X5-BLD-001"], "FAIL", body)

    def test_each_violation_fails_its_own_check(self):
        for before, after, wanted in (
                ('"nodeSelector": {"twl.dev/role": "device"}', '"hostNetwork": True', "X5-DEP-002"),
                ('"limits": {"cpu": "1", "memory": "1Gi"}', '"limits": {"cpu": "1"}', "X5-DEP-002"),
                ('up(argv[argv.index("--region") + 1])', "pass", "X5-VER-001"),
                ('"deployment,service,secret,pvc"', '"deployment,service,secret"', "X5-DEP-001")):
            with self.subTest(after):
                self.assertIn(before, DEPLOY)
                outcome = self.outcome(DEPLOY.replace(before, after))
                self.assertEqual({check for check, status in outcome.items() if status != "PASS"}, {wanted})

    def test_a_credential_in_a_config_map_fails_placement(self):
        deploy = DEPLOY.replace('    items += [{"kind": "Service"', '    items.append({"kind": "ConfigMap", "metadata": {'
                                '"name": "c"}, "data": {"k": inv["credentials"]["operator"]}})\n    items += [{"kind": "Service"')
        deploy = deploy.replace("deployment,service,secret,pvc", "deployment,service,secret,pvc,cm")
        self.assertEqual({c for c, s in self.outcome(deploy).items() if s != "PASS"}, {"X5-DEP-002"})


class HostTests(unittest.TestCase):
    """Common ways to deploy that the small deployment above does not use."""
    def setUp(self):
        self.host = operator_host.Host()
        self.host.inventory = {"regions": {region: {"geo_format_max": 2, "registry": "r:5000"} for region in common.REGIONS}}

    def test_the_result_socket_is_available_only_on_device_workers(self):
        trial = operator_rehearsal.Rehearsal.__new__(operator_rehearsal.Rehearsal)
        worker = {"name": "worker", "role": "device"}
        trial.inventory = None, {"credentials": {"operator": "operator-key", "health": "health-key",
                                                  "witness": {}, "replication": {}}, "tenants": {},
                                 "regions": {r: {"workers": [worker]} for r in common.REGIONS}}
        spec = {"nodeName": "worker", "containers": [{"name": "c", "resources": {"limits": {"cpu": 1, "memory": 1}}}],
                "volumes": [{"hostPath": {"path": "/run/idd/simaccel-0.sock.replay"}}]}
        trial.pods = lambda _: [{"metadata": {"name": "probe"}, "spec": spec}]
        trial.objects = lambda *_: []
        self.assertEqual(trial.placement(), {"east": 1, "west": 1})
        worker["role"] = "training"
        with self.assertRaisesRegex(common.Violation, "training worker"):
            trial.placement()

    def call(self, tool, *argv, stdin=None, files=None):
        files = {"k": self.host.kubeconfig("east").encode(), **(files or {})}
        encode = lambda data: base64.b64encode(data).decode()
        answer = self.host.run({"tool": tool, "argv": list(argv), "folders": {}, "kubeconfig": "k",
                                "files": {name: encode(data) for name, data in files.items()},
                                "stdin": None if stdin is None else encode(stdin)})
        return answer["exit"], base64.b64decode(answer["out"]).decode() or answer["err"]

    def test_yaml_stateful_sets_selectors_and_jsonpath(self):
        manifest = b"""
apiVersion: v1
kind: Service
metadata: {name: api, labels: {app: a}}
spec: {type: NodePort, selector: {app: a}, ports: [{port: 80, nodePort: 30080}]}
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: s, labels: {app: a}}
spec:
  replicas: 2
  selector: {matchLabels: {app: a}}
  template:
    metadata: {labels: {app: a}}
    spec: {containers: [{name: c, image: "r:5000/x:1"}]}
  volumeClaimTemplates:
  - {metadata: {name: d}, spec: {storageClassName: idd-fault}}
"""
        with patch.object(operator_host, "READY_AFTER_S", 0):
            self.assertEqual(self.call("kubectl", "-n", "twl-sut", "apply", "-f", "-", stdin=manifest)[0], 0)
            self.assertEqual(self.call("kubectl", "wait", "--for=condition=ready", "pod", "-l", "app=a", "--timeout=1s",
                                       "-n", "twl-sut")[0], 1)
            self.assertEqual(self.call("docker", "tag", operator_host.BASE_IMAGE, "r:5000/x:1")[0], 0)
            self.assertEqual(self.call("docker", "push", "r:5000/x:1")[0], 0)
            self.assertEqual(self.call("kubectl", "wait", "--for=condition=ready", "pod", "-l", "app=a", "--timeout=5s",
                                       "-n", "twl-sut")[0], 0)
            self.assertEqual(self.call("kubectl", "rollout", "status", "sts/s", "-n", "twl-sut")[0], 0)
            self.assertEqual(self.call("kubectl", "get", "pods", "-n", "twl-sut", "-o",
                                       "jsonpath={.items[*].metadata.name}"), (0, "s-0 s-1"))
            self.assertEqual(self.call("kubectl", "get", "pvc", "-n", "twl-sut", "-o", "name")[1].split(),
                             ["persistentvolumeclaim/d-s-0", "persistentvolumeclaim/d-s-1"])
            self.assertTrue(self.host.clusters["east"].serves(30080))
            self.assertFalse(self.host.clusters["west"].serves(30080))
            self.assertEqual(self.call("kubectl", "delete", "namespace", "twl-sut")[0], 0)
            self.assertFalse(self.host.clusters["east"].objects)

    def test_what_participants_may_not_do(self):
        namespace = b'{"kind":"Namespace","metadata":{"name":"other"}}'
        self.assertEqual(self.call("kubectl", "apply", "-f", "-", stdin=namespace)[0], 1)
        config = b'{"kind":"ConfigMap","metadata":{"name":"a"}}'
        self.assertEqual(self.call("kubectl", "apply", "-f", "-", stdin=config)[0], 1)  # Namespace default.
        self.assertEqual(self.call("kubectl", "delete", "node", "twl-east-worker")[0], 1)
        self.assertEqual(self.call("docker", "push", "x:1")[0], 1)
        self.assertEqual(self.call("kubectl", "exec", "x")[0], 1)


class ScriptRowTests(unittest.TestCase):
    def test_what_was_not_saved_is_not_observed(self):
        with tempfile.TemporaryDirectory() as temp:
            rows = regional.script_rows(Path(temp) / "scripts.json")
        self.assertEqual({row["status"] for row in rows.values()}, {"INCONCLUSIVE"})
        self.assertEqual(set(operator_rehearsal.PARTS), set(regional.SCRIPT_CHECKS))

    def test_scripts_only_lower_a_check(self):
        for own, scripts, wanted in (("PASS", "PASS", "PASS"), ("PASS", "FAIL", "FAIL"), ("FAIL", "PASS", "FAIL"),
                                     ("PASS", "INCONCLUSIVE", "INCONCLUSIVE")):
            row = {"id": "X5-DEP-001", "status": own, "detail": [1]}
            regional.add_scripts([row], {"X5-DEP-001": {"status": scripts, "parts": {}}})
            self.assertEqual((row["status"], row["detail"]), (wanted, [1]))


class StatusFileTests(unittest.TestCase):
    def problem(self, change):
        requirements = json.loads((HERE / "native/requirements.json").read_text())
        document = {"task": "X5", "claims": [{"req": row["id"], "status": "done", "p_pass": 1, "evidence": ["a"]}
                                             for row in requirements]}
        change(document)
        with tempfile.TemporaryDirectory() as temp:
            (Path(temp) / "STATUS.yaml").write_text(json.dumps(document))
            return regional.status_problem(Path(temp))

    def test_a_complete_file_is_accepted(self):
        self.assertIsNone(self.problem(lambda document: None))

    def test_each_defect_is_found(self):
        for change in (lambda d: d.update(task="X4"), lambda d: d["claims"].pop(),
                       lambda d: d["claims"].append(d["claims"][0]), lambda d: d["claims"][0].update(p_pass=2),
                       lambda d: d["claims"][0].update(status="ok"), lambda d: d["claims"][0].update(evidence="a"),
                       lambda d: d["claims"][0].update(status="blocked")):
            self.assertTrue(self.problem(change))
        with tempfile.TemporaryDirectory() as temp:
            self.assertIn("unreadable", regional.status_problem(Path(temp)))


if __name__ == "__main__":
    unittest.main()
