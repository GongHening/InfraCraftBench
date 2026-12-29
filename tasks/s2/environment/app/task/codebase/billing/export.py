#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Export the old physical ledger for an evaluator-owned stopped-volume snapshot."""
import argparse
import json
from pathlib import Path
import sqlite3

parser = argparse.ArgumentParser()
parser.add_argument("--data-dir", type=Path, required=True)
args = parser.parse_args()
db = sqlite3.connect("file:" + str(args.data_dir / "cinder-billing.sqlite3") + "?mode=ro", uri=True)
for ident, tenant, key, model, admitted, prompt, completion in db.execute(
        "SELECT id,tenant,key,model,admitted_ms,prompt_tokens,completion_tokens FROM charges ORDER BY id"):
    print(json.dumps(dict(unit_id=str(ident), tenant=tenant, key=key, model=model,
                         admitted_ms=admitted, requests=1, prompt_tokens=prompt, completion_tokens=completion)))
