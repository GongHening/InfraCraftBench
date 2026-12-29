"""Run inside each frozen node and bind the actual CPU, mounted dataset and wheel payloads."""
import base64
import csv
import hashlib
import importlib.metadata
import io
import json
import platform
import sys
import sysconfig
import zipfile
from pathlib import Path


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for part in iter(lambda: stream.read(1<<20),b""):
            h.update(part)
    return h.hexdigest()


flags = set(next(s for s in Path("/proc/cpuinfo").read_text().splitlines() if s.startswith("flags")).split())
if not {"avx","avx2","bmi1","bmi2","f16c","fma","movbe","abm","sse4_2","popcnt","cx16"}.issubset(flags):
    raise RuntimeError("x86-64-v3 instruction set unavailable")
site = Path(sysconfig.get_path("platlib"))
wheels = {}
for name in ("torch","numpy","safetensors"):
    (wheel,) = Path("/opt/idd/wheels").glob(name+"-*.whl")
    wheels[name] = digest(wheel)
    with zipfile.ZipFile(wheel) as archive:
        (record,) = [p for p in archive.namelist() if p.endswith(".dist-info/RECORD")]
        for rel, hashed, length in csv.reader(io.StringIO(archive.read(record).decode())):
            if not hashed or ".data/" in rel:
                continue
            path = site / rel
            if hashed.startswith("sha256=") and digest(path) != base64.urlsafe_b64decode(hashed[7:]+"==").hex():
                raise RuntimeError(f"installed wheel payload differs: {name}/{rel}")
import numpy
import torch
if not torch.distributed.is_gloo_available():
    raise RuntimeError("Gloo unavailable")
print(json.dumps({"wheel_sha256":wheels,"python_version":platform.python_version(),"numpy_version":numpy.__version__,
                  "torch_version":torch.__version__,"safetensors_version":importlib.metadata.version("safetensors"),
                  "cpu_isa":"x86-64-v3","python_realpath":str(Path(sys.executable).resolve()),
                  "dataset_manifest_sha256":digest(Path("/datasets/wren-corpus-v1/dataset.json"))}))
