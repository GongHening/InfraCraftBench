#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""halyard-ledger-export: print every ledger row of a stopped billing data directory as JSON lines."""
import argparse
import json
import sqlite3
import sys
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", required=True)
    args = parser.parse_args()
    path = Path(args.data_dir) / "ledger.sqlite3"
    if not path.is_file():
        print("no ledger at " + str(path), file=sys.stderr)
        return 2
    db = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    rows = db.execute("SELECT unit_id, tenant, unit_key, model, admitted_ms, requests, prompt_tokens, "
                      "completion_tokens FROM ledger ORDER BY unit_id")
    for unit_id, tenant, key, model, admitted, requests, prompt, completion in rows:
        print(json.dumps({"unit_id": unit_id, "tenant": tenant, "unit_key": key, "release": model, "adapter": None,
                          "template": None, "admitted_ms": admitted, "requests": requests,
                          "prompt_tokens": prompt, "completion_tokens": completion}))
    db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
