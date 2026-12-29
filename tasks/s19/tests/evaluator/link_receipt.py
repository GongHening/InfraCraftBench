"""Validate the kernel's JSON dump of one S19 partition table."""


def dropped_packets(detail):
    """Both hooks must be live. A stalled transport may only send in one direction."""
    table = detail["table"]
    peer = detail["addresses"][1]
    hooks = {"incoming": ("input", "saddr"), "outgoing": ("output", "daddr")}
    chains, counts = set(), {}
    for entry in detail["ruleset"]["nftables"]:
        if "chain" not in entry and "rule" not in entry:
            continue
        row = entry.get("chain") or entry["rule"]
        if row["family"] != "ip" or row["table"] != table:
            raise ValueError("foreign firewall entry")
        if "chain" in entry:
            name = row["name"]
            if (name in chains or row["hook"] != hooks[name][0] or row["type"] != "filter"
                    or row["policy"] != "accept" or row["prio"] != -10):
                raise ValueError("unexpected partition hook")
            chains.add(name)
        else:
            name = row["chain"]
            match, counter, verdict = row["expr"]
            payload = {"protocol": "ip", "field": hooks[name][1]}
            if (name in counts or verdict != {"drop": None} or
                    match != {"match": {"op": "==", "left": {"payload": payload}, "right": peer}}):
                raise ValueError("unexpected partition match or verdict")
            packets = counter["counter"]["packets"]
            if type(packets) is not int or packets < 0:
                raise ValueError("invalid packet counter")
            counts[name] = packets
    if chains != hooks.keys() or counts.keys() != hooks.keys():
        raise ValueError("missing partition direction")
    return counts
