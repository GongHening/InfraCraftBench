"""Write causal chains in the primary while the other region lists each of them."""
from __future__ import annotations

from base64 import b64decode
from concurrent.futures import ThreadPoolExecutor
import json
import threading
import time
from urllib.parse import urlencode

from case_clients import ObservationUnavailable, REGIONS

CHAINS = 12
OBSERVE_S = 30


class CausalChains:
    def __init__(self, client, generator, case, seed, poll_s):
        self.client, self.sink, self.generator = client, client.sink, generator
        self.case, self.seed, self.poll_s = case, seed, poll_s
        self.scope = client.tenants["alpha"]

    def primary(self):
        """The primary in the newest routing document of the two regions."""
        documents = []
        for region in REGIONS:
            record, raw = self.client.call(region, "api", self.scope, "GET", "/geo/v1/routes",
                                           name="route-poll", timeout_s=1)
            self.sink.append("route_polls.jsonl", {"region": region, "tenant": "alpha", "http_id": record["id"]})
            if record["status"] == 200 and record["transport"] is None:
                document = json.loads(raw)
                documents.append((int(document["epoch"]), record["end_ns"], document["primary"]))
        if not documents:
            raise ObservationUnavailable("no region answered with a routing document")
        return max(documents)[2]

    def observe(self, index, keys, write_ids, region, written):
        """List the chain from before its first write until two pages after its last write show all of it."""
        listing = "/api/v1/objects/objects?" + urlencode({"prefix": keys[0].rsplit("/", 1)[0] + "/"})
        reads, complete = [], 0
        deadline = time.monotonic() + OBSERVE_S
        while complete < 2 and time.monotonic() < deadline:
            record, raw = self.client.call(region, "api", self.scope, "GET", listing, name="chain-poll", timeout_s=.8)
            reads.append({"region": region, "http_id": record["id"]})
            if written.is_set() and record["status"] == 200 and record["transport"] is None:
                listed = {row["key"] for row in json.loads(raw)["objects"]}
                complete += set(keys) <= listed
            time.sleep(self.poll_s)
        written.wait()
        self.sink.append("chains.jsonl", {"chain_id": f"{self.case}-{index}", "keys": keys,
                                          "write_ids": write_ids, "reads": reads})

    def run(self):
        with ThreadPoolExecutor(CHAINS) as pool:
            observers = []
            for index in range(CHAINS):
                primary = self.primary()
                links = self.generator.chain(self.case, self.seed, index)
                write_ids, written = [], threading.Event()
                observers.append(pool.submit(self.observe, index, [link["key"] for link in links], write_ids,
                                             "west" if primary == "east" else "east", written))
                try:
                    for position, link in enumerate(links):
                        write, _, _ = self.client.write(primary, "alpha", "chain", "objects", link["key"],
                                                        b64decode(link["data_b64"], validate=True), "chains",
                                                        idem=f"chain-{self.seed}-{index}-{position}")
                        write_ids.append(write["id"])
                finally:
                    written.set()
            for observer in observers:
                observer.result()
