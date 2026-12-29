#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""ledger-export: print every ledger row of a stopped billing data directory as JSON lines."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ledger import Ledger  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True, help="copy of $IDD_DATA_DIR/billing")
    args = parser.parse_args()
    path = args.data_dir / "ledger.sqlite3"
    if not path.is_file():
        parser.error("no ledger.sqlite3 in " + str(args.data_dir))
    ledger = Ledger(str(path), read_only=True)
    out = sys.stdout
    for row in ledger.rows():
        out.write(json.dumps(row, separators=(",", ":")) + "\n")
    out.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())
