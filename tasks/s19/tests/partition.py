"""Bidirectional link drop in a single evaluator-owned worker network namespace."""
from concurrent.futures import Future
from ipaddress import IPv4Address
import json
import os
import secrets
import subprocess
import threading
import time


def privileged(*command):
    return [*command] if os.geteuid() == 0 else ["sudo", "-n", *command]


class Partition:
    """Pin one endpoint across process restarts. Never touch the host firewall."""

    def __init__(self, observer, peers):
        left, right = peers
        info = observer.cluster.info
        nodes = [p["node"] for p in peers]
        addresses = [str(IPv4Address(info[node]["address"])) for node in nodes]
        if len(set(addresses)) != 2 or not all(n.startswith("worker-") for n in nodes):
            raise ValueError("partition requires two distinct workers")
        self.table = "s19_" + secrets.token_hex(10)
        self.detail = {"nodes": nodes, "addresses": addresses, "table": self.table}
        self.released = Future()
        self.cancel = threading.Event()
        self.net = open(f"/proc/{left['pid']}/ns/net", "rb")
        try:
            if (os.path.samestat(os.fstat(self.net.fileno()), os.stat("/proc/self/ns/net"))
                    or not observer.process(left) or not observer.process(right)):
                raise RuntimeError("no live isolated stage pair at partition trigger")
            self.detail["netns"] = os.fstat(self.net.fileno()).st_ino
        except BaseException:
            self.net.close()
            raise

    def nft(self, *args, script=None):
        # sudo closes inherited descriptors. Refer to the observer's still-open fd.
        namespace = f"/proc/{os.getpid()}/fd/{self.net.fileno()}"
        command = privileged("nsenter", "--net=" + namespace, "nft", *args)
        return subprocess.run(command, input=script, text=True, stdout=subprocess.PIPE,
                              timeout=5, check=True).stdout

    def start(self, seconds):
        # The internal Docker bridge supplies IPv4 addresses. Cover established
        # and new flows, including rendezvous and probes on arbitrary ports.
        peer = self.detail["addresses"][1]
        script = f"create table ip {self.table}\n"
        for chain, hook, field in (("incoming", "input", "saddr"), ("outgoing", "output", "daddr")):
            script += (f"add chain ip {self.table} {chain} {{ type filter hook {hook} priority -10; policy accept; }}\n"
                       f"add rule ip {self.table} {chain} ip {field} {peer} counter drop\n")
        try:
            self.nft("-f", "-", script=script)
            self.at_ns = time.monotonic_ns()
            self.until = self.at_ns + seconds * 1_000_000_000
            threading.Thread(target=self._release, daemon=True).start()
        except BaseException:
            try:
                self.nft("delete", "table", "ip", self.table)
            finally:
                self.net.close()
            raise

    def _release(self):
        # The fault clock must advance even if the status or events API hangs.
        try:
            try:
                self.cancel.wait(max(0, self.until - time.monotonic_ns()) / 1e9)
                self.detail["ruleset"] = json.loads(self.nft("-j", "list", "table", "ip", self.table))
                self.detail["sample_ns"] = time.monotonic_ns()
            finally:
                self.nft("delete", "table", "ip", self.table)
                released = time.monotonic_ns()
            self.released.set_result(released)
        except BaseException as error:
            self.released.set_exception(error)
        finally:
            self.net.close()

    def close(self):
        self.cancel.set()
        self.released.result()
