"""Bind a native check result to recorded HTTP observations for each exercised seed."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys
import zlib


def capture(native, ledger, destination):
    with destination.open("w") as stream:
        for check in ledger:
            runs, notes = check.get("runs"), check.get("notes")
            if check["status"] not in ("PASS", "FAIL") or not isinstance(notes, list) or len(notes) != runs:
                continue
            identity = check["id"]
            for ordinal in range(1, runs + 1):
                source = native / "tests" / identity / f"run-{ordinal}" / "requests.jsonl"
                if not source.is_file():
                    continue
                count = Counter()
                first_sent, last_ended = None, 0
                digest = hashlib.sha256()
                with source.open("rb") as observations:
                    for line in observations:
                        digest.update(line)
                        row = json.loads(line)
                        sent, ended = row["sent_ns"], row["ended_ns"]
                        if type(sent) is not int or type(ended) is not int or not 0 < sent <= ended:
                            continue
                        count[str(row["status"])] += 1
                        first_sent = sent if first_sent is None else min(first_sent, sent)
                        last_ended = max(last_ended, ended)
                if not count:
                    continue
                result = {"case_id": f"{identity}/run-{ordinal}", "seed_ordinal": ordinal,
                          "native_seed": ordinal * 1000 + zlib.crc32(identity.encode()) % 997,
                          "acquisition": "complete", "native_check_verdict": check["status"],
                          "wire_record_count": sum(count.values()), "http_outcomes": count,
                          "first_sent_ns": first_sent, "last_ended_ns": last_ended,
                          "wire_source": source.relative_to(native.parent).as_posix(), "wire_sha256": digest.hexdigest()}
                stream.write(json.dumps(result) + "\n")


if __name__ == "__main__":
    native = Path(sys.argv[1])
    capture(native, json.loads((native / "tests.json").read_text()), Path(sys.argv[2]))
