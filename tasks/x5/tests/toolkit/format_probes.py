#!/usr/bin/env python3
"""Probe malformed replication before the continuing workload starts."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from capture import Artifacts
from case_clients import Client, ObservationUnavailable, REGIONS
from phase_plan import load_generator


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
        if response["status"] != 200 or response["transport"] is not None:
            raise ObservationUnavailable(f"format probe could not commit its marker: {response['id']}")
        # A watchdog expiry leaves the observation incomplete, never an invented missing marker.
        visible = [self.client.marker_until(self.secondary, "alpha", "markers", key, timeout_s=180)]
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grading", required=True, type=Path)
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--seed", required=True, type=int)
    parser.add_argument("--primary", choices=REGIONS, default="east")
    args = parser.parse_args()
    args.out.mkdir(mode=0o700)
    client = Client(Artifacts(args.out), json.loads(args.inventory.read_text()))
    FormatProbes(client, load_generator(args.grading / "workload_gen.py"), args.seed, args.primary).run()


if __name__ == "__main__":
    main()
