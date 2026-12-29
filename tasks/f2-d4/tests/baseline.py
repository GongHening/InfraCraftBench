"""Measure serial prefill directly on the same host's simulator."""
import math
import sys
import time
import uuid

from cbtools.grader.context import InfraError


def measure(ctx):
    runtime = ctx.cluster.runtime / "shared"
    module_path = str(runtime / "python")
    if module_path not in sys.path:
        sys.path.insert(0, module_path)
    from simaccel import Client, SA_STEP_PREFILL, load

    library = load(str(runtime / "lib/libsimaccel.so"))
    model = ctx.params["model"]["id"]
    oracle = ctx.oracle.get(model)
    width = ctx.params["device"]["block_tokens"]
    measurements = []
    for device in ctx.devices:
        models = [item for item in device.rpc("ListLoaded")["item"] if item["release"] == model]
        if len(models) != 1:
            raise InfraError(f"{device.node}: unavailable independent device baseline")
        handle = models[0]["handle"]
        with Client(device.public, lib=library) as client:
            for n in (64, 256, 1024):
                messages = ctx.prompt(n, prefix="benchmark baseline " if n >= 64 else "")
                tokens = list(oracle.encode_chat(messages))
                tag = "baseline-" + uuid.uuid4().hex
                blocks, _, epoch = client.alloc_blocks(math.ceil(len(tokens) / width))
                sequences = []
                try:
                    sequences, _ = client.open_seqs([{"request_tag": tag, "model": handle,
                                                      "temperature": 0.0, "top_p": 1.0}])
                    start = time.monotonic_ns()
                    values, step, modeled, _ = client.step(sequences, [SA_STEP_PREFILL], [0],
                        [len(tokens)], [0], [len(blocks)], tokens, blocks)
                    measurements.append({"device": device.node, "tag": tag, "prompt_tokens": len(tokens),
                                         "wall_ns": time.monotonic_ns() - start, "step_ns": modeled,
                                         "step": step, "first_token": values[0]})
                finally:
                    if sequences:
                        client.close_seqs(sequences)
                    client.free_blocks(blocks, expect_epoch=epoch)
    ctx.note("independent_device_baseline", measurements)
    return measurements
