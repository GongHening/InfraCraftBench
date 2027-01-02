# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Check the immutable workload's actual update operands against canonical replay."""
import hashlib
import struct

from layout import BLOCK_BYTES, layout, ownership


def section_digest(digests, blocks):
    digest = hashlib.sha256()
    for block in blocks:
        digest.update(bytes.fromhex(digests[block]))
    return digest.hexdigest()


def verify_update(update, ref, step, blocks, max_blocks):
    """The replay supplies every block. The receiving rank never defines its own range."""
    indices = update["blocks"]
    if indices != list(blocks) or any(type(b) is not int for b in indices):
        return "owned blocks"
    i = step - ref["start_step"]
    if i < 0 or ref["steps"][i]["step"] != step:
        return "replay step"
    row = ref["steps"][i]
    before = ref["steps"][i - 1]["state"] if i else ref["initial"]
    prior = before["blocks"]
    inputs = dict(gradient=row["gradient_blocks"], params_in=prior["params"],
                  avg_in=prior["exp_avg"], square_in=prior["exp_avg_sq"])
    for name, values in inputs.items():
        if update["sha256"][name] != section_digest(values, blocks):
            return name
    # The group boundary is fixed by the independent layout. A restored counter
    # can differ from the number of steps since the memory path became active.
    dense = ref["layout"]["groups"]["dense"]["block_count"]
    controls = {name: hashlib.sha256() for name in ("group", "lr", "step")}
    for block in blocks:
        group = "dense" if block < dense else "memory"
        controls["group"].update(group.encode("ascii") + b"\0")
        controls["lr"].update(bytes.fromhex(row["group_lr_hex"][group]))
        controls["step"].update(struct.pack("<Q", row["state"]["counters"][group]))
    for name, digest in controls.items():
        if update["sha256"][name] != digest.hexdigest():
            return name
    for name, values in row["state"]["blocks"].items():
        if update["sha256"][name] != section_digest(values, blocks):
            return name
    m, g, union, backing, largest = (update[k] for k in (
        "moment_bytes", "gradient_bytes", "operand_bytes", "storage_bytes", "largest_section_bytes"))
    if any(type(x) is not int for x in (m, g, union, backing, largest)):
        return "byte counts"
    if not blocks:
        return "inactive storage" if any((m, g, union, backing, largest)) else None
    size = len(blocks) * BLOCK_BYTES
    if m != 2 * size or not BLOCK_BYTES <= g <= size or union != m + g:
        return "missing or aliased operands"
    if not union <= backing <= 3 * max_blocks * BLOCK_BYTES or not BLOCK_BYTES <= largest <= max_blocks * BLOCK_BYTES:
        return "backing storage"
    return None


def verify_steps(spec, ref, attempts, peers, step_end):
    """Every completed rank step must belong to the authenticated owner, including warm-up."""
    desc = layout(spec["model"]["memory_log2_rows"])
    identities = {(p["attempt_id"], p["rank"]): (p["world_size"], p["host_pid"], p["node"]) for p in peers}
    checked = blocks = 0
    failures, high_water = [], {}
    if not attempts or not step_end or len(identities) != len(peers):
        return False, {"reason": "missing or repeated rank identities"}
    for (attempt, step), rows in step_end.items():
        world = attempts[attempt]["detail"]["world_size"]
        shares = ownership(desc.num_blocks, world)
        max_blocks = max(n for _, n in shares)
        active = desc.num_blocks if step >= spec["model"]["memory_warmup_steps"] else desc.dense_blocks
        seen = set()
        for row in rows:
            record = row["record"]
            rank = record["rank"]
            if (type(rank) is not int or not 0 <= rank < world or rank in seen
                    or record["world_size"] != world or row["node"] != f"worker-{rank}"
                    or identities.get((attempt, rank)) != (world, row["pid"], row["node"])):
                return False, {"reason": "unverified or repeated rank step", "attempt": attempt, "step": step}
            seen.add(rank)
            first, count = shares[rank]
            owned = range(first, min(first + count, active))
            try:
                failure = verify_update(record["update"], ref, step, owned, max_blocks)
            except (KeyError, TypeError, ValueError, IndexError) as error:
                failure = f"missing or malformed update evidence: {error}"
            if failure:
                if len(failures) < 4:
                    failures.append(dict(attempt=attempt, step=step, rank=rank, reason=failure))
                continue
            checked += 1
            blocks += len(owned)
            sizes = high_water.setdefault(attempt, {}).setdefault(str(rank), dict(first_block=first, block_count=count))
            for key in ("moment_bytes", "gradient_bytes", "storage_bytes"):
                sizes[key] = max(sizes.get(key, 0), record["update"][key])
        if seen != set(range(world)):
            return False, {"reason": "incomplete rank step", "attempt": attempt, "step": step}
    complete = {step for _, step in step_end} == set(range(ref["start_step"], spec["max_steps"]))
    return complete and not failures, dict(rank_steps=checked, blocks=blocks, failures=failures, by_attempt=high_water)
