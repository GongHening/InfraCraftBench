"""Small reproducible arrival and prompt classes for the single-host profile."""
import csv
import hashlib
import json
from pathlib import Path
import random


FILES = {
    "CONV": "AzureLLMInferenceTrace_conv.csv",
    "CODE": "AzureLLMInferenceTrace_code.csv",
    "PREFIX": "toolagent_trace.jsonl",
}


def generate(root: Path):
    root.mkdir(exist_ok=True, parents=True)
    for name in ("CONV", "CODE"):
        rng = random.Random(73881 + len(name) + (name == "CODE"))
        with (root / FILES[name]).open("w") as stream:
            writer = csv.writer(stream)
            writer.writerow(("TIMESTAMP", "ContextTokens", "GeneratedTokens"))
            for sequence in range(1600):
                large = sequence % 11 == 0
                maximum = 1024 if name == "CONV" else 1568
                prompt = rng.randint(640, maximum) if large else rng.randint(32, maximum // 3)
                output = rng.randint(64, 144) if large else rng.randint(14, 72)
                writer.writerow((f"{sequence // 10}.{sequence % 10}", prompt, output))
    rng = random.Random(745186)
    with (root / FILES["PREFIX"]).open("w") as stream:
        for sequence in range(1600):
            group = rng.randrange(7)
            length = rng.randrange(1032, 1732)
            row = {
                "timestamp": sequence // 5 * 3000,
                "input_length": length,
                "output_length": rng.randrange(16, 70),
                "hash_ids": [str(group), f"group-{group}", f"tail-{sequence}", f"tail2-{sequence}"],
            }
            stream.write(json.dumps(row) + "\n")
    hashes = {name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in FILES.values()}
    (root / "manifest.json").write_text(json.dumps({"version": 1, "files": hashes}, indent=2) + "\n")
