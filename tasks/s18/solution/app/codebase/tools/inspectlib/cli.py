# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Read-only checkpoint inspector. All output, including usage errors, is one JSON object."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from osprey_format import parity, shards
from osprey_format.common import Invalid, manifest_at
from osprey_format.layout import WORLDS, read_plan
from osprey_format.legacy import Legacy


def inspect(directory, detailed=True):
    directory = Path(directory)
    manifest = manifest_at(directory)
    if manifest.get("format") == "osprey-ckpt-v1":
        return Legacy(directory, manifest).inspect(), manifest
    return shards.inspect(directory, manifest, detailed=detailed), manifest


def run(argv):
    if len(argv) == 2 and argv[0] in ("verify", "show"):
        info, _ = inspect(argv[1], detailed=argv[0] == "show")
        return (info if argv[0] == "show" else dict(valid=True, format=info["format"])), 0
    if len(argv) == 4 and argv[0] == "plan" and argv[2] == "--world-size":
        if argv[3] not in {str(w) for w in WORLDS}:
            return dict(error="usage", detail="world size must divide 12"), 2
        info, manifest = inspect(argv[1], detailed=False)
        if info["format"] not in ("osprey-ckpt-v2", parity.FORMAT):
            raise Invalid("invalid_manifest", "plan requires v2 or v3")
        plan = read_plan(manifest, int(argv[3]))
        if info["format"] == parity.FORMAT:
            plan["repairs"] = info["repairs"]
        return plan, 0
    if len(argv) == 3 and argv[0] == "diff":
        left, right = (inspect(p)[0]["digests"]["params"] for p in argv[1:])
        return dict(equal=left == right, left=left, right=right), 0 if left == right else 1
    return dict(error="usage", detail="expected verify DIR, show DIR, or plan DIR --world-size W"), 2


def main(argv=None):
    try:
        result, code = run(sys.argv[1:] if argv is None else argv)
    except Invalid as error:
        result, code = dict(valid=False, error=error.code, detail=str(error)), 3
    except Exception as error:
        result, code = dict(error="internal", detail=str(error)), 4
    print(json.dumps(result, separators=(",", ":"), allow_nan=False))
    return code
