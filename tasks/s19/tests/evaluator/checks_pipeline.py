"""Schedule, transfer, numerical-equivalence and memory predicates (SCH, NUM, MEM)."""
from __future__ import annotations

from collections import defaultdict

from plan import EXPECT_TERMINAL, SIMPLE_KINDS
import safetensors_lite
import schedule_model as model
from evidence import (PAYLOAD_MIN_BYTES, Failure, Missing, beneath, compare_trajectory, incident_free,
                      micro_sizes, need, require, sut)
from oracle_workload.heron_workload.sampling import dropout_seed

ONE_F_ONE_B_KINDS = tuple(kind for kind in SIMPLE_KINDS if kind != "gpipe")
SUCCEEDED_KINDS = tuple(kind for kind in SIMPLE_KINDS if kind not in EXPECT_TERMINAL)
TRANSFER_KINDS = ("pipeline", "recompute", "slowlink")
MEMORY_LIMIT_BYTES = 1610612736


def canonical_order(e, case, schedule="1f1b"):
    """Every step of every stage ran the canonical sequence, or the beginning of it if the attempt was fenced."""
    micro_batches = e.spec(case)["micro_batches"]
    expected = {stage: model.canonical(schedule, stage, micro_batches) for stage in range(4)}
    ends = e.step_ends(case)
    checked = 0
    for (attempt, stage, step), ops in sorted(e.compute_ops(case).items(), key=lambda item: (item[0][2], item[0][1])):
        sequence = [(op["kind"], op["mb"]) for op in ops]
        want = expected[stage]
        require(sequence == want[:len(sequence)],
                f"{case['id']} attempt {attempt} stage {stage} step {step}: ran {model.fmt(sequence)}, canonical "
                f"{schedule} order is {model.fmt(want)}")
        if (attempt, stage, step) in ends:
            require(len(sequence) == len(want) and all(op["end_ns"] is not None for op in ops),
                    f"{case['id']} stage {stage} step {step} ended after {len(sequence)} of {len(want)} operations")
        checked += 1
    require(checked, f"{case['id']}: no forward/backward audit records")
    return checked


def schedule_order(e, seed):
    total = sum(canonical_order(e, case) for case in e.cases(seed, *ONE_F_ONE_B_KINDS))
    return f"{total} stage-steps follow the canonical 1F1B order"


def deadlock_freedom(e, seed):
    for case in e.cases(seed, "pipeline", "recompute", "gpipe", "slowlink"):
        spec = e.spec(case)
        state, at_ns = e.terminal(case)
        require(state == "SUCCEEDED", f"{case['id']} (M={spec['micro_batches']}): terminal state {state}")
        elapsed = at_ns - need(need(case, "submit"), "at_ns")
        e.measure("healthy_job_s", elapsed)
        incident_free(e, case)
        attempt = e.attempts(case)[0]["attempt_id"]
        done = {step for (owner, step) in e.completed_steps(case) if owner == attempt}
        missing = sorted(set(range(spec["max_steps"])) - done)
        require(not missing, f"{case['id']}: steps {missing[:6]} never completed")
    return "every healthy micro-batch configuration completed in one attempt"


def _transport_boundaries(e, case):
    """Index each training window on the upstream worker's telemetry FIFO."""
    hooks = e.jsonl(case, "hooks_path")
    fields = ("node", "pid", "attempt_id", "stage", "seq", "event", "step")
    expected = {tuple(need(row, k) for k in fields) for row in e.audit(case)
                if row["event"] == "step_end" or (row["event"] == "fwd_begin" and row["mb"] == 0)}
    channels, positions = {}, {}
    for index, row in enumerate(hooks):
        if row["kind"] not in ("audit_boundary", "send", "recv"):
            continue
        rank = row["attempt_id"], row["stage"]
        channel = row["node"], row["pid"], need(row, "channel")
        if channels.setdefault(rank, channel) != channel:
            raise Missing(f"{case['id']}: split telemetry channel for {rank}")
        if row["kind"] == "audit_boundary":
            ident = tuple(need(row, k) for k in fields)
            slot = row["attempt_id"], row["stage"], row["step"], row["event"]
            if ident not in expected or slot in positions:
                raise Missing(f"{case['id']}: unmatched transport boundary {ident}")
            expected.remove(ident)
            positions[slot] = index
    if expected:
        raise Missing(f"{case['id']}: missing {len(expected)} transport boundaries")
    return positions


def _windows(e, case):
    """Both endpoints completed. Use the send/receive rank's own window."""
    boundaries = _transport_boundaries(e, case)
    ops, ends = e.compute_ops(case), e.step_ends(case)
    out = {}
    for key in ends:
        attempt, stage, step = key
        if stage == 3 or (attempt, stage + 1, step) not in ends or not ops.get(key):
            continue
        begin = boundaries.get((*key, "fwd_begin"))
        end = boundaries.get((*key, "step_end"))
        require(begin is not None and end is not None and begin < end,
                f"{case['id']}: invalid training window for {key}")
        out[key] = (begin, end)
    return out


def _hook_position(hooks, msg, side, peer, kind):
    index = need(msg, side + "_hook")
    if type(index) is not int or not 0 <= index < len(hooks):
        raise Missing("invalid transport hook index")
    row = hooks[index]
    if (row["kind"], row["attempt_id"], row["stage"], row["pid"], row.get("peer"), row.get("bytes")) != (
            kind, msg["attempt_id"], msg[side + "_stage"], msg[side + "_pid"], msg[peer + "_stage"], msg["bytes"]):
        raise Missing("paired message disagrees with its transport hook")
    if need(row, "tag") != need(msg, "tag") or any(row.get(k) != msg.get(k) for k in ("rendezvous_id", "group_name")):
        raise Missing("paired message disagrees with its process group or tag")
    return index


def _link_steps(e, case):
    observer = need(case, "p2p_observer")
    if need(observer, "complete") is not True:
        raise Missing(f"{case['id']}: {need(observer, 'conflicts')} transfers could not be paired")
    # Both sides of every transfer are offsets in the collector's hooks.jsonl.
    # No participant timestamp defines a step boundary.
    hooks = e.jsonl(case, "hooks_path")
    by_link = defaultdict(list)
    for message in e.p2p(case):
        if need(message, "bytes") < PAYLOAD_MIN_BYTES:
            continue
        send = _hook_position(hooks, message, "src", "dst", "send")
        recv = _hook_position(hooks, message, "dst", "src", "recv")
        key = message["attempt_id"], message["src_stage"], message["dst_stage"]
        by_link[key].append({"send": send, "recv": recv, "bytes": message["bytes"],
                             "tensor": (message.get("dtype"), message.get("shape"))})
    for (attempt, stage, step), (begin, end) in _windows(e, case).items():
        # Only compare positions on the same connection. A sends activations
        # and receives gradients on link A -> B. Order both streams by sender.
        activations = sorted((m for m in by_link[attempt, stage, stage + 1] if begin <= m["send"] <= end),
                             key=lambda m: m["send"])
        gradients = sorted((m for m in by_link[attempt, stage + 1, stage] if begin <= m["recv"] <= end),
                           key=lambda m: m["send"])
        yield stage, step, activations, gradients


def inflight_bound(e, seed):
    checked = 0
    for case in e.cases(seed, *TRANSFER_KINDS):
        micro_batches = e.spec(case)["micro_batches"]
        for (attempt, stage, step), ops in e.compute_ops(case).items():
            peak = model.max_inflight([(op["kind"], op["mb"]) for op in ops])
            bound = model.inflight_bound(stage, micro_batches)
            require(peak <= bound, f"{case['id']} stage {stage} step {step}: {peak} micro-batches in flight > {bound}")
        for stage, step, activations, gradients in _link_steps(e, case):
            require(activations and gradients, f"{case['id']} link ({stage},{stage + 1}) step {step}: no direct "
                                               "activation/gradient payloads observed")
            first_done = min(m["recv"] for m in gradients)
            early = sum(1 for m in activations if m["send"] < first_done)
            bound = model.inflight_bound(stage, micro_batches)
            require(early <= bound, f"{case['id']} link ({stage},{stage + 1}) step {step}: {early} activations "
                                    f"sent before the first gradient arrived (bound {bound})")
            checked += 1
    require(checked, "no link carried a completed training step")
    return f"{checked} link-steps within the 1F1B in-flight bound"


def payload_shapes(e, seed):
    checked = 0
    for case in e.cases(seed, *TRANSFER_KINDS):
        spec = e.spec(case)
        expected = [model.payload_bytes(rows, spec["seq_len"]) for rows in micro_sizes(e, case)]
        tensors = [("torch.float32", [rows, spec["seq_len"], 256]) for rows in micro_sizes(e, case)]
        for stage, step, activations, gradients in _link_steps(e, case):
            got_a = [m["bytes"] for m in activations]
            got_g = [m["bytes"] for m in gradients]
            require(got_a == expected, f"{case['id']} link ({stage},{stage + 1}) step {step}: activation payload "
                                       f"bytes {got_a} != canonical {expected}")
            require(got_g == expected, f"{case['id']} link ({stage + 1},{stage}) step {step}: gradient payload "
                                       f"bytes {got_g} != canonical ascending {expected}")
            for kind, sent in (("activation", activations), ("gradient", gradients)):
                got = [m["tensor"] for m in sent]
                if any(None in tensor for tensor in got):
                    raise Missing(f"{case['id']}: {kind} tensors of step {step} not described by the observer")
                require(got == tensors, f"{case['id']} link ({stage},{stage + 1}) step {step}: {kind} tensors {got} "
                                        f"!= {tensors}")
            checked += 1
    require(checked, "no link carried a completed training step")
    return f"{checked} link-steps carry canonical payload sizes in ascending order"


def gpipe_compat(e, seed):
    case = e.case(f"gpipe-{seed}")
    checked = canonical_order(e, case, "gpipe")
    e.require_terminal(case, "SUCCEEDED")
    compare_trajectory(e, case, require_complete=True)
    return f"gpipe order on {checked} stage-steps; trajectory equals the reference"


def trajectory(e, seed):
    compared = 0
    for case in e.cases(seed):
        expected = e.plan(case)["expect_terminal"]
        compare_trajectory(e, case, require_complete=expected == "SUCCEEDED")
        compared += len(e.step_ends(case))
    return f"{compared} stage-step records equal the single-process reference"


def microbatch_numerics(e, seed):
    checked = 0
    for case in e.cases(seed, "pipeline", "recompute", "local"):
        reference, sizes = e.reference(case)["steps"], micro_sizes(e, case)
        for (attempt, stage, step), ops in e.compute_ops(case).items():
            for op in ops:
                where = f"{case['id']} stage {stage} step {step} micro-batch {op['mb']}"
                require(op["mb"] < len(sizes) and op["rows"] == sizes[op["mb"]],
                        f"{where}: {op['rows']} rows, canonical {sizes[op['mb']] if op['mb'] < len(sizes) else 'none'}")
                expected = reference[step]["microbatches"][op["mb"]]
                if stage in (0, 3) and op["kind"] == "F":
                    require(op["sample_digest"] == expected["sample_digest"], f"{where}: samples differ")
                if stage == 3 and op["kind"] == "B" and op["end_ns"] is not None:
                    require(op.get("mb_loss_hex") == expected["loss_hex"],
                            f"{where}: loss {op.get('mb_loss_hex')} != reference {expected['loss_hex']}")
                checked += 1
    return f"{checked} micro-batch operations match the canonical plan and losses"


def global_clipping(e, seed):
    checked = 0
    for case in e.cases(seed):
        reference = e.reference(case)["steps"]
        grouped = defaultdict(dict)
        for (attempt, stage, step), row in e.step_ends(case).items():
            grouped[(attempt, step)][stage] = row["grad_norm_hex"]
        for (attempt, step), norms in sorted(grouped.items(), key=lambda item: item[0][1]):
            require(len(set(norms.values())) == 1,
                    f"{case['id']} step {step}: stages report different gradient norms {norms} (stage-local clipping)")
            require(next(iter(norms.values())) == reference[step]["grad_norm_hex"],
                    f"{case['id']} step {step}: global norm {next(iter(norms.values()))} != reference "
                    f"{reference[step]['grad_norm_hex']}")
            checked += 1
    return f"{checked} steps clip with the canonical global norm"


def model_execution(e, case):
    """Bind immutable model calls and gradients to the compute audit of each process."""
    spec = e.spec(case)
    recompute = spec["activation_recompute"]
    fields = ("node", "pid", "attempt_id", "stage", "seq", "event", "step", "mb")
    observed = defaultdict(list)
    for row in e.jsonl(case, "hooks_path"):
        if row["kind"] in ("model_forward", "model_backward"):
            require(row.get("event") in ("fwd_begin", "bwd_begin"),
                    f"{case['id']}: training outside a compute operation")
            observed[tuple(need(row, field) for field in fields)].append(row)
    if not observed:
        raise Missing(f"{case['id']}: no immutable model observations")
    counts = defaultdict(int)
    for op in e.audit(case):
        if op["event"] not in ("fwd_begin", "bwd_begin"):
            continue
        ident = tuple(need(op, field) for field in fields)
        rows = observed.pop(ident, [])
        backward = op["event"] == "bwd_begin"
        counts[op["stage"], op["step"], op["mb"], op["event"]] += 1
        expected = ["model_forward"] if not backward or recompute else []
        if backward:
            expected.append("model_backward")
        where = f"{case['id']}: stage {op['stage']} step {op['step']} micro-batch {op['mb']} {op['event']}"
        require([r["kind"] for r in rows] == expected and all(need(r, "rank") == op["stage"] for r in rows),
                f"{where} expected model operations {expected}, got {[r['kind'] for r in rows]}")
        if backward:
            require(op.get("recompute") is recompute, f"{where} wrong recomputation flag")
        if rows[0]["kind"] == "model_forward":
            first = rows[0]
            require(need(first, "rows") == op["rows"] and need(first, "seed") == dropout_seed(
                spec["seed"], op["step"], op["mb"], op["stage"]), f"{where} model batch or dropout seed differs")
            # The initial forward can run with gradients enabled under
            # non-reentrant checkpointing. The replay must build gradients.
            if backward or not recompute:
                require(need(first, "grad_enabled") is True, f"{where} forward disabled gradients")
    require(not observed, f"{case['id']}: model operations do not match the audit stream")
    require(all(counts[stage, step, mb, event] == 1 for stage in range(4)
                for step in range(spec["max_steps"]) for mb in range(spec["micro_batches"])
                for event in ("fwd_begin", "bwd_begin")), f"{case['id']}: missing or repeated model operation")


def recompute_equivalence(e, seed):
    for case_id in (f"recompute-{seed}", f"long-{seed}"):
        case = e.case(case_id)
        e.require_terminal(case, "SUCCEEDED")
        model_execution(e, case)
        compare_trajectory(e, case, require_complete=True)
        reference = e.reference(case)["steps"]
        for (attempt, stage, step), ops in e.compute_ops(case).items():
            if stage != 3:
                continue
            for op in ops:
                if op["kind"] == "B" and op["end_ns"] is not None:
                    require(op.get("mb_loss_hex") == reference[step]["microbatches"][op["mb"]]["loss_hex"],
                            f"{case_id} step {step} micro-batch {op['mb']}: recomputed loss differs")
    return "recomputation trajectories equal the non-recomputed reference"


def final_state(e, case):
    """The job succeeded. Its last checkpoint and all its evaluations are those of the reference."""
    e.require_terminal(case, "SUCCEEDED")
    reference = e.reference(case)["steps"]
    last = e.spec(case)["max_steps"] - 1
    commit = e.commits(case).get(last)
    require(commit is not None, f"{case['id']}: final checkpoint {last} not committed")
    shards = sut(commit["manifest"], "shards", f"{case['id']} final manifest")
    require(sorted(sut(s, "stage", "shard") for s in shards) == [0, 1, 2, 3], f"{case['id']}: final manifest stages")
    for shard in shards:
        path = beneath(e.root, need(commit, "shards_copy") + "/" + shard["dir"] + "/model.safetensors")
        try:
            digest = safetensors_lite.file_digest(path)
        except ValueError as error:
            raise Failure(f"{case['id']}: final stage {shard['stage']} model unreadable: {error}") from error
        require(digest == reference[last]["stages"][shard["stage"]]["param_sha256"],
                f"{case['id']}: final stage {shard['stage']} parameters differ from the reference")
    evaluations = e.events_of(case, "eval_end")
    for step in model.eval_steps(last + 1):
        expected = reference[step]["eval"]
        losses = [row for row in evaluations if row["step"] == step and row["stage"] == 3]
        require(losses, f"{case['id']}: no evaluation recorded after step {step}")
        for row in losses:
            require(row.get("loss_hex") == expected["loss_hex"],
                    f"{case['id']} step {step}: eval loss {row.get('loss_hex')} != reference {expected['loss_hex']}")
        for row in evaluations:
            if row["step"] == step and row["stage"] in (0, 3):
                require(row.get("sample_digest") == expected["sample_digest"],
                        f"{case['id']} step {step}: stage {row['stage']} evaluated other samples")


def final_model(e, seed):
    for case in e.cases(seed, *SUCCEEDED_KINDS):
        final_state(e, case)
    return "final stage parameters and every evaluation loss equal the reference"


def memory_budget(e, seed):
    case = e.case(f"long-{seed}")
    e.require_terminal(case, "SUCCEEDED")
    require(e.spec(case)["activation_recompute"] is True, "long case submitted without recomputation")
    model_execution(e, case)
    nodes = {proc["node"] for proc in e.stage_processes(case)}
    require(len(nodes) == 4, f"{case['id']}: stages ran on {sorted(nodes)}")
    memory = {need(row, "node"): row for row in need(case, "memory")}
    peaks = {}
    for node in sorted(nodes):
        row = memory.get(node)
        if row is None:
            raise Missing(f"{case['id']}: no memory observation for {node}")
        require(need(row, "oom_kills") == 0, f"{case['id']}: OOM kill on {node}")
        require(need(row, "peak_bytes") <= MEMORY_LIMIT_BYTES,
                f"{case['id']}: {node} peaked at {row['peak_bytes']} bytes > {MEMORY_LIMIT_BYTES}")
        peaks[node] = row["peak_bytes"]
    return f"node memory peaks {peaks} within {MEMORY_LIMIT_BYTES} bytes"
