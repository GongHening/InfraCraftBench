#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""halyard-ledger-export: print every ledger row of a stopped billing data directory as JSON lines."""
import argparse
import json
import sqlite3
import sys
from pathlib import Path

from ledger import charges


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", required=True)
    args = parser.parse_args()
    path = Path(args.data_dir) / "ledger.sqlite3"
    if not path.is_file():
        print("no ledger at " + str(path), file=sys.stderr)
        return 2
    db = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    for row in charges(db):
        row.pop("total_tokens")
        print(json.dumps(row))
    db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
