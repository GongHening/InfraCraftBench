"""Reduce the Docker-specific deployment lifecycle from observed operations."""
from common import NS, coverage, require, rows

REGIONS = {"east", "west"}


def lifecycle(evidence, case):
    commands = {entry["operation"]: entry for entry in rows(case, "docker_commands")}
    operations = {"build", "up", "status", "down", "down-again", "up-again"} if case["family"] == "steady" else {
        "upgrade", "down", "down-again",
    }
    coverage(operations <= commands.keys(), f"missing lifecycle operations {sorted(operations - commands.keys())}")
    for name in sorted(operations):
        item = commands[name]
        evidence.path(item["raw"])
        require(item["exit_code"] == 0 and item["end_ns"] >= item["start_ns"],
                f"Docker lifecycle operation {name} did not complete successfully")
    for item in (commands["down"], commands["down-again"]):
        require(item["running_after"] == [], "Docker deployment left a live regional process after down")
    if case["family"] == "upgrade":
        return {"operations": sorted(operations)}
    startup_s = max(commands[name]["end_ns"] - commands[name]["start_ns"]
                    for name in ("up", "up-again")) / NS
    status = commands["status"]
    require(status["ready"] and set(status["regions"]) == REGIONS, "Docker status did not observe both regions ready")
    opening, closing = commands["up"]["container_ids"], commands["up-again"]["container_ids"]
    require(len(set(opening.values())) == len(set(closing.values())) == 2 and
            not set(opening.values()).intersection(closing.values()), "up-again did not start two new regional processes")
    scrapes = rows(case, "readiness")
    for region in REGIONS:
        observed = [evidence.http(case, item["http_id"]) for item in scrapes if item["region"] == region]
        coverage(len(observed) >= 31 and observed[-1]["end_ns"] - observed[0]["send_ns"] >= 30 * NS,
                 f"{region} Docker readiness window is shorter than 30 seconds")
        coverage(all(item.get("transport") != "timeout" for item in observed),
                 f"{region} readiness observation timed out")
        require(all(evidence.ok(item) and evidence.json_body(case, item) == {"ready": True} for item in observed),
                f"{region} failed authenticated /readyz in the restart window")
    restarts = rows(case, "restart_samples", 2)
    require(restarts[0]["observed"] == restarts[-1]["observed"], "regional process restarted during readiness")
    return {"operations": sorted(operations), "readiness_reads": len(scrapes), "initial": opening,
            "after_restart": closing, "startup_s": startup_s}
