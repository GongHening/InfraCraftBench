"""Measure the single-host equivalent of regional placement and transit isolation."""
from common import coverage, require, rows

REGIONS = ("east", "west")
TRAIN_CASES = {"switchover", "regionloss", "partition"}


def _inspect(evidence, record):
    [entry] = evidence.json(record["inspect"])
    return entry


def _networks(inspection):
    return set(inspection["NetworkSettings"]["Networks"])


def placement(evidence, case):
    final = {record["role"]: _inspect(evidence, record) for record in rows(case, "network-roles", 4)}
    bridges = {record["name"]: _inspect(evidence, record) for record in rows(case, "networks", 3)}
    require(all(net["Driver"] == "bridge" and net["Internal"] for net in bridges.values()),
            "all case networks must be internal Docker bridges")
    platforms = {region: _networks(final[region]) for region in REGIONS}
    east, west = platforms["east"], platforms["west"]
    require(len(east) == len(west) == 1 and not east.intersection(west),
            "east and west platforms must have disjoint bridged networks")
    witness = _networks(final["witness"])
    require(len(witness) == 1 and not witness.intersection(east | west),
            "witness backplane must be isolated from both regional namespaces")
    require(_networks(final["wan"]) == east | west | witness == set(bridges),
            "the WAN must be the shared transit between the two regions and witness")
    for route in [f"{region}-replication" for region in REGIONS]:
        coverage(any(record.get("route") == route and record.get("connected") is True
                     for record in rows(case, "wan-observations")), f"missing actual transit on {route}")

    found = set()
    persistent = {}
    for record in rows(case, "roles"):
        label = record["role"]
        inspection = _inspect(evidence, record)
        if label not in {f"{region}-platform" for region in REGIONS} and "-worker-" not in label:
            continue
        found.add(label)
        # The inspection follows the start. A rank that already exited, for example because its platform was
        # stopped by the worker-loss drill, keeps its identity and placement but no longer has a process.
        state = inspection["State"]
        ran = state["Pid"] > 0 or (state["Status"] in ("exited", "dead")
                                   and not state["StartedAt"].startswith("0001-"))
        require(inspection["Id"] == record["id"] and ran
                and inspection["Config"]["Labels"]["org.infracraftbench.role"] == label,
                f"container evidence does not bind to {label}")
        config = inspection["HostConfig"]
        require(not config["Privileged"] and config["NetworkMode"] != "host"
                and config.get("PidMode") != "host" and config.get("IpcMode") != "host"
                and config["ReadonlyRootfs"] and config["NanoCpus"] > 0 and config["Memory"] > 0,
                f"{label} lacks private namespaces or assigned CPU and memory bounds")
        region = label.split("-", 1)[0]
        require(_networks(inspection) == platforms[region], f"{label} was placed outside its regional bridge")
        mounts = {item["Destination"]: item for item in inspection["Mounts"]}
        require(not any("docker.sock" in item["Source"] or "docker.sock" in item["Destination"]
                        for item in mounts.values()), f"{label} has access to a container runtime socket")
        if label.endswith("-platform"):
            require(mounts["/journal"]["RW"] and not mounts["/case"]["RW"]
                    and not mounts["/run/idd"]["RW"], f"{label} has incorrect state or device socket permissions")
            persistent[region] = mounts["/journal"]["Source"]
        else:
            require(not mounts["/opt/idd/train"]["RW"] and not mounts["/attempt"]["RW"]
                    and not mounts["/run/idd"]["RW"] and mounts["/work"]["RW"],
                    f"{label} has incorrect training, audit or writable work volume permissions")
    require(len(set(persistent.values())) == 2, "regional journals are not distinct")
    coverage({f"{region}-platform" for region in REGIONS} <= found, "missing platform placement")
    if case["family"] in TRAIN_CASES:
        coverage({f"{region}-worker-{rank}" for region in REGIONS for rank in (0, 1)} <= found,
                 "missing training rank placement")
    return {"regional_networks": {region: next(iter(names)) for region, names in platforms.items()},
            "checked_roles": sorted(found)}
