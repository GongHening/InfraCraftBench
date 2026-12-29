# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Load adapter: JSON lines on stdin, one shared Client, concurrent calls (sdk.md Section 3)."""
import json
import sys
import threading
import time

from .client import Client
from .testee import chat

_write_lock = threading.Lock()


def emit(value):
    line = json.dumps(value, ensure_ascii=False) + "\n"
    with _write_lock:
        sys.stdout.write(line)
        sys.stdout.flush()


def invoke(client, command):
    delay = command.get("at_epoch_ms", 0) / 1000.0 - time.time()
    if delay > 0:
        time.sleep(delay)
    args = dict(command["args"])
    limit = command.get("abort_after_events")
    if limit:
        seen = [0]

        def on_event(_content):
            seen[0] += 1
            return seen[0] < limit
        args["_on_event"] = on_event
    try:
        result = chat(client, command["id"], args)
    except Exception as error:  # surfaced to the evaluator, never swallowed
        result = {"id": command["id"], "result": "runtime_error", "detail": repr(error)}
    emit({"id": command["id"], "sdk_result": result})


def main():
    client, workers = None, []
    for line in sys.stdin:
        if not line.strip():
            continue
        command = json.loads(line)
        cmd = command.get("cmd")
        if cmd == "connect":
            config = command["config"]
            client = Client(config["base_url"], config["api_key"], billing_url=config.get("billing_url"),
                            timeout_ms=config.get("timeout_ms", 30000), max_retries=config.get("max_retries", 1),
                            backoff_ms=config.get("backoff_ms", 200), session=config.get("session"))
            emit({"result": "connected"})
        elif cmd == "submit":
            if client is None:
                raise SystemExit("connect first")
            worker = threading.Thread(target=invoke, args=(client, command), daemon=True)
            worker.start()
            workers.append(worker)
        elif cmd == "drain":
            for worker in workers:
                worker.join()
            emit({"result": "drained"})
            return 0
        else:
            raise SystemExit("unknown load command: %r" % (cmd,))
    return 0


if __name__ == "__main__":
    sys.exit(main())
