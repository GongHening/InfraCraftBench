#!/usr/bin/env python3
"""Evaluator engine host. Runs as a SEPARATE process that imports the submitted
loader; the grader process never imports submission code.

Protocol: one JSON command per stdin line. Every reply is a frame on stdout:
4-byte big-endian header length, UTF-8 JSON header, then `payload` raw bytes
when the header has a nonzero `payload`. The parent hashes streamed bytes itself.
"""
import argparse
import json
import os
import struct
import sys
import traceback


def emit(out, header, payload=b""):
    header = dict(header, payload=len(payload))
    data = json.dumps(header).encode()
    out.write(struct.pack(">I", len(data)) + data)
    if payload:
        out.write(payload)
    out.flush()


def describe(exc):
    return {"ok": False, "error_type": type(exc).__name__, "code": getattr(exc, "code", None),
            "retryable": getattr(exc, "retryable", None), "message": str(exc)[:500]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--loader-path", required=True)
    args = parser.parse_args()
    out = sys.stdout.buffer
    sys.stdout = sys.stderr  # stray prints from the library must not corrupt frames
    sys.path.insert(0, args.loader_path)
    try:
        import bramble_loader
    except Exception as exc:  # noqa: BLE001 - reported to the parent
        emit(out, {"event": "import", **describe(exc)})
        return 3
    emit(out, {"event": "import", "ok": True, "version": getattr(bramble_loader, "__version__", None)})
    loaders, releases = {}, {}
    for line in sys.stdin:
        try:
            command = json.loads(line)
        except ValueError:
            emit(out, {"ok": False, "error_type": "protocol", "message": "bad command"})
            continue
        name = command.get("cmd")
        try:
            if name == "quit":
                for release in releases.values():
                    try:
                        release.close()
                    except Exception:  # noqa: BLE001
                        pass
                emit(out, {"ok": True})
                return 0
            if name == "open":
                url = command["daemon"]
                key = (url, command.get("lease_ttl_ms"))
                if key not in loaders:
                    try:
                        loaders[key] = bramble_loader.Loader(url, lease_ttl_ms=command.get("lease_ttl_ms") or 30000,
                                                             timeout_s=10.0)
                    except TypeError:
                        loaders[key] = bramble_loader.Loader(url)
                loader = loaders[key]
                kwargs = {}
                if command.get("expected_root") is not None:
                    kwargs["expected_root"] = command["expected_root"]
                if command.get("active"):
                    release = loader.open_active(command["model"], **kwargs)
                else:
                    release = loader.open(command["model"], command["version"], **kwargs)
                releases[command["handle"]] = release
                files = {n: len(v) for n, v in release.files.items()}
                emit(out, {"ok": True, "root": getattr(release, "root", None), "files": files})
            elif name == "identity":
                release = releases[command["handle"]]
                emit(out, {"ok": True, "model": release.model, "version": release.version,
                           "manifest": release.manifest})
            elif name == "stream":
                release = releases[command["handle"]]
                for file_name in sorted(release.files, key=lambda n: n.encode()):
                    view = release.files[file_name]
                    emit(out, {"ok": True, "file": file_name, "length": len(view)}, bytes(view))
                emit(out, {"ok": True, "done": True})
            elif name == "status":
                release = releases[command["handle"]]
                emit(out, {"ok": True, "lease_lost": bool(getattr(release, "lease_lost", False))})
            elif name == "close":
                release = releases.pop(command["handle"])
                release.close()
                emit(out, {"ok": True})
            else:
                emit(out, {"ok": False, "error_type": "protocol", "message": "unknown command"})
        except Exception as exc:  # noqa: BLE001 - any library failure is data for the parent
            detail = describe(exc)
            detail["trace"] = traceback.format_exc()[-1500:]
            emit(out, detail)
    return 0


if __name__ == "__main__":
    os.environ.setdefault("PYTHONDONTWRITEBYTECODE", "1")
    sys.exit(main())
