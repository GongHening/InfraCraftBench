# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SIGTERM receipts and process exits on the single node's clock."""

from _b2_wire import poll

EXIT_MS = 5000


def signal_running(ctx, running):
    ctx.check(running, "no running service to signal")
    # The node records exit in a separate goroutine. A fast exit may be
    # timestamped between signal delivery and creation of the receipt.
    prior = len(ctx.restarts_or_exits(0))
    signals = []
    for node, service in running:
        receipt = ctx.cluster.signal(service["name"], "TERM", node=node)
        ctx.check(receipt["pid"] == service["pid"] and receipt["signal"] == "TERM"
                  and type(receipt.get("time_ms")) is int,
                  f"SIGTERM not confirmed for {service['name']} pid {service['pid']}")
        signals.append({"service": service["name"], **receipt})
    ctx.note("signals", signals)
    sent = {(s["service"], s["pid"]): s["time_ms"] for s in signals}

    def matching_exits():
        return [e for e in ctx.restarts_or_exits(0)[prior:]
                if e["kind"] == "exit" and (e["service"], e["pid"]) in sent]

    return sent, matching_exits


def all_exited(sent, exits):
    return sent.keys() <= {(e["service"], e["pid"]) for e in exits}


def judge_exits(ctx, sent, exits, limit_ms=EXIT_MS):
    ctx.note("exits", exits)
    ctx.check(all_exited(sent, exits), f"a server process was still running {limit_ms} ms after SIGTERM")
    for e in exits:
        elapsed = max(0, e["time_ms"] - sent[e["service"], e["pid"]])
        ctx.check(e["detail"] == "exit_code=0", f"exit after SIGTERM: {e['detail']}, expected exit code 0")
        ctx.check(0 <= elapsed <= limit_ms, f"exit {elapsed} ms after SIGTERM (limit {limit_ms} ms)")


def wait_for_exits(ctx, sent, matching_exits, limit_ms=EXIT_MS, probe=None):
    # Polling can cross the deadline. Only the event timestamps decide timeliness.
    def stopped():
        if all_exited(sent, matching_exits()):
            return True
        if probe:
            probe()
        return False

    poll(stopped, limit_ms / 1000 + 1, 0.05)
    exits = matching_exits()
    judge_exits(ctx, sent, exits, limit_ms)
    return exits
