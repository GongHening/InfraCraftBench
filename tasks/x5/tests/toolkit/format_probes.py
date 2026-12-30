"""Probe malformed replication before the continuing workload starts."""
from __future__ import annotations

import json

from case_clients import REGIONS, expect


class FormatProbes:
    def __init__(self, client, generator, seed, primary):
        self.client, self.sink, self.generator = client, client.sink, generator
        self.seed, self.primary = seed, primary
        self.secondary = "west" if primary == "east" else "east"

    def state(self, region):
        call, status = self.client.json(region, "admin", self.client.keys["health"], "/geo/v1/status",
                                        name="format-before-after")
        observed = {
            "http_id": call["id"],
            "epoch": status["epoch"],
            "holder": status["primary"],
            "position": status["replication"]["inbound"]["applied_position"],
            "format": status["replication"]["negotiated_format"],
        }
        # The HTTP id is retained independently of the stable state bytes compared by the check.
        self.sink.append("format-state-reads.jsonl", {"region": region, **observed})
        observed.pop("http_id")
        return status, self.sink.put(json.dumps(observed, sort_keys=True).encode())

    def marker(self, sequence):
        data = self.generator.marker_payload(self.seed, sequence)
        key = self.generator.marker_key("format-probe", sequence)
        write, response, _ = self.client.write(self.primary, "alpha", "marker", "markers", key, data, "format-probe",
                                               idem=f"format-marker-{self.seed}-{sequence}")
        expect(response, 200, "the marker after a refused batch")
        visible = self.client.marker_until(self.secondary, "alpha", "markers", key, timeout_s=180)
        self.sink.append("markers.jsonl", {"seq": sequence, "key": key, "write_id": write["id"], "visible": visible})
        return write["id"]

    def run(self):
        for index, region in enumerate(REGIONS):
            peer = "west" if region == "east" else "east"
            for offset, (name, fmt, body) in enumerate((
                    ("unknown-format", 255, b'{"records":[]}'),
                    ("garbage-batch", 1, b'not-json'))):
                status, before = self.state(region)
                request = {"X-Geo-Format": str(fmt), "X-Geo-Source-Region": peer,
                           "X-Geo-Epoch": status["epoch"], "Content-Type": "application/json"}
                key = self.client.keys["replication"][peer + "_to_" + region]
                probe, _ = self.client.call(region, "replication", key, "POST", "/replication/v1/batches",
                                             payload=body, headers=request, name="format-rejection", timeout_s=5)
                _, after = self.state(region)
                marker = self.marker(100000 + index * 2 + offset)
                self.sink.append("format_probes.jsonl", {
                    "name": name, "region": region, "http_id": probe["id"], "state_before": before,
                    "state_after": after, "marker_write_id": marker})
