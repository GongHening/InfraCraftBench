#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Concurrent integration adapter: one shared Client instance per SDK client.

The evaluator sends JSON lines near their scheduled time; completions may be
out of order. The ordinary sdk-testee remains the F2 serial framed protocol.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import sys
import threading
import time
from cinder import Client

output_lock = threading.Lock()


def output(value):
    with output_lock:
        print(json.dumps(value, separators=(",", ":")), flush=True)


def main():
    client = None
    futures = []
    with ThreadPoolExecutor(max_workers=2048) as pool:
        def invoke(command):
            delay = command["at_epoch_ms"]/1000-time.time()
            if delay > 0:
                time.sleep(delay)
            start = time.time()*1000
            try:
                value = client.chat(command["args"])
            except Exception as error:
                value = dict(result="runtime_error", detail=str(error))
            output(dict(id=command["id"], started_epoch_ms=start, finished_epoch_ms=time.time()*1000, sdk_result=value))
        for line in sys.stdin:
            command = json.loads(line)
            if command["cmd"] == "connect":
                if client is not None:
                    raise ValueError("one connect per load process")
                client = Client(command["config"])
                output(dict(result="connected"))
            elif command["cmd"] == "submit":
                if client is None:
                    raise ValueError("connect first")
                futures.append(pool.submit(invoke,command))
            elif command["cmd"] == "drain":
                for future in futures:
                    future.result()
                output(dict(result="drained"))
                return
            else:
                raise ValueError("unknown load command")


if __name__ == "__main__":
    main()
