"""Predicates over local behavioral observations (one call per check and seed).

Every function takes (ctx, seed) and returns a detail dict on PASS. It raises
AssertionError/Violation on a contract breach (FAIL), Missing when an
observation is absent (INCONCLUSIVE) and InfraError for evaluator faults.
"""
import math
import re
import xml.etree.ElementTree as ET

import metric_checks
from metric_checks import metric, parse_metrics

from common import CHUNK, InfraError, Missing, Violation, check, corrupt_deliveries, need, sliding_max, stdev

HEX64 = re.compile(r"^[0-9a-f]{64}$")
BURST = 4 * 1024 * 1024
EVENT_TYPES = {"rollout.started", "rollout.canary_passed", "rollout.completed", "rollout.aborted",
               "rollout.rolled_back", "node.peer_blacklisted"}


# -- access helpers --------------------------------------------------------------
def plan(ctx, seed, name, complete=True):
    """The observations of one plan. Without `complete`, also those of a plan that the submission broke off."""
    obs = ctx.local.get((seed, name))
    if obs is None:
        raise Missing("local plan {} was not executed for seed {}".format(name, seed))
    if obs.get("infra"):
        if str(obs["infra"]).startswith("evaluator facility"):
            raise InfraError(obs["infra"])
        raise Missing(obs["infra"])
    if complete and obs.get("fatal"):
        raise Violation(obs["fatal"])
    return obs


def probe_of(obs, name):
    row = obs.get("probes", {}).get(name)
    need(row is not None, "the {} probe did not run".format(name))
    check("violation" not in row, "{}: {}".format(name, row.get("violation")))
    need("missing" not in row, "the {} probe broke off: {}".format(name, row.get("missing")))
    return row


def origin_probe(ctx, seed, name):
    """A probe of the basic plan that ends before its rollouts, so their outcome does not matter."""
    obs = ctx.local.get((seed, "basic")) or {}
    if name not in obs.get("probes", {}):
        obs = plan(ctx, seed, "basic")
    return obs, probe_of(obs, name)


def rollout(obs, label):
    rows = [r for r in obs.get("rollouts", []) if r.get("label") == label]
    need(rows, "no rollout of {} recorded".format(label))
    return rows[-1]


def window(obs, label, after=60.0):
    info = rollout(obs, label)
    need(info.get("status") == 201, "rollout of {} was not accepted".format(label))
    end = info.get("terminal_t") or obs.get("t_end") or info["t_ack"]
    # The next rollout has a budget of its own.
    later = [r["t_send"] for r in obs["rollouts"] if r.get("t_send", 0.0) > info["t_ack"]]
    return info["t_ack"] - 0.5, min([end + after, obs.get("t_end", end + after), *later])


def chunk_records(obs, digests, start=None, end=None, sources=("egress", "fabric")):
    rows = []
    for source in sources:
        for record in obs.get(source, []):
            if record.get("digest") in digests and (start is None or record["t0"] >= start) and (end is None or record["t0"] <= end):
                rows.append(dict(record, proxy=source))
    return sorted(rows, key=lambda r: r["t0"])


def release(obs, label):
    need(label in obs.get("releases", {}), "oracle for {} missing".format(label))
    return obs["releases"][label]


def verified_dir(obs, node, root):
    entry = obs.get("dirs", {}).get(node, {}).get(root)
    return entry if entry and entry.get("verified") is True else None


def first_active(obs, node, root):
    times = [a["t"] for a in obs.get("active", []) if a["node"] == node and a.get("root") == root]
    return min(times) if times else None


def failed(record):
    status = record.get("status") or 0
    return status >= 500 or status == 429 or record.get("aborted") or not record.get("complete") or \
        record.get("injected") in ("503", "stall")


def failure_end(record):
    if record.get("client_abort_t") is not None:
        # A retry is provably early only if even the earliest possible close was too recent.
        if record.get("injected") == "stall":
            return record.get("client_abort_not_before", record["client_abort_t"])
        return record.get("t_last") or record["t0"]
    return record.get("t1") or record["t0"]


def oracle_files_match(stream, files_sha, sizes):
    need(isinstance(stream, dict), "no stream result")
    check(stream.get("ok"), "streaming the loaded release failed: {}".format(stream.get("error")))
    got = stream.get("files", {})
    check(set(got) == set(sizes), "loader exposed files {} instead of {}".format(sorted(got), sorted(sizes)))
    for name, info in got.items():
        check(info["length"] == sizes[name] and info["received"] == sizes[name], "{}: wrong length".format(name))
        check(info["sha256"] == files_sha[name], "{}: bytes differ from the release".format(name))


def file_digests(obs, label):
    info = release(obs, label)
    need(info.get("sha256"), "oracle file digests missing for " + label)
    return info["sha256"], info["files"]


def code_of(load):
    opened = (load or {}).get("open") or {}
    return opened.get("code")


# -- checks ----------------------------------------------------------------------
def regression(ctx, seed):
    obs = plan(ctx, seed, "basic")
    deploy = obs["deploy"]
    need(deploy["rc"] is not None, "deploy observation watchdog expired")
    check(deploy["rc"] == 0, "local deploy rc={}".format(deploy["rc"]))
    check(all(deploy["ready"].values()), "components not ready: {}".format(deploy["ready"]))
    check(all(isinstance(p, int) and p > 0 for p in deploy["pids"].values()), "pid files missing: {}".format(deploy["pids"]))
    endpoints = deploy.get("endpoints") or {}
    check(set(endpoints.get("nodes", {})) == set(obs["nodes"]) and endpoints.get("origin") and endpoints.get("controller"),
          "endpoints.json incomplete")
    for label in ("r0", "r1"):
        check(rollout(obs, label).get("terminal") == "completed", "legacy rollout of {} did not complete".format(label))
    origin = probe_of(obs, "origin")["releases"]
    for label, row in origin.items():
        check(row["v1"]["status"] == 200 and row["v1"]["equal"], "{}: v1 manifest changed".format(label))
    reg = probe_of(obs, "regression")
    check(reg["range"]["status"] == 206 and reg["range"]["ok"], "file Range GET regressed")
    check(reg["open_range"]["status"] == 206 and reg["open_range"]["ok"], "open-ended file Range GET regressed")
    check(reg["bad_range"]["status"] == 416, "unsatisfiable Range answered {}".format(reg["bad_range"]["status"]))
    check(reg["missing_file"] == {"status": 404, "code": "NOT_FOUND"},
          "file missing from a sealed version: {}".format(reg["missing_file"]))
    check(all(reg["list"]["versions"].get(v) is True for v in ("r0", "r1", "r2")), "version listing regressed")
    check(reg["unauthenticated"]["status"] == 401, "unauthenticated upload accepted")
    check(reg["unknown_model"]["status"] == 404 and reg["unknown_model"]["code"] == "NOT_FOUND", "unknown model")
    check(reg["draft_manifest"]["status"] == 409 and reg["draft_manifest"]["code"] == "NOT_SEALED", "draft manifest")
    sha1, sizes1 = file_digests(obs, "r1")
    for node, row in reg["daemons"].items():
        release_api(obs, node, row)
        check(row["version"]["status"] == 200 and row["version"]["state"] == "ready", node + ": legacy version state")
        check(row["unknown"]["status"] == 404 and row["unknown"]["code"] == "NOT_FOUND", node + ": unknown version")
        check(row["pin"]["status"] == 201 and row["unpin"]["status"] == 204 and row["unpin_again"]["status"] == 404,
              node + ": legacy pin API")
        check((row["load"].get("open") or {}).get("ok"), node + ": legacy Loader.open failed: {}".format(row["load"].get("open")))
        oracle_files_match(row["load"].get("stream"), sha1, sizes1)
    ids = reg["rollout_list"]["expected_ids"]
    check(reg["rollout_list"]["status"] == 200 and set(ids) <= set(reg["rollout_list"]["ids"]), "rollout listing")
    check(reg["rollout_unknown"]["status"] == 404, "unknown rollout id")
    errors = probe_of(obs, "rollout_errors")
    check(errors["valid"]["status"] == 201, "rollout back to r1: {}".format(errors["valid"]))
    for name, (status, code) in ROLLOUT_ERRORS.items():
        check(errors[name] == {"status": status, "code": code}, "{}: got {}, expected {} {}".format(
            name, errors[name], status, code))
    selftest = obs.get("selftest") or {}
    need(selftest.get("rc") is not None, "selftest observation watchdog expired")
    check(selftest.get("rc") == 0 and selftest.get("junit"), "selftest.sh failed: {}".format(selftest))
    try:
        suite = ET.parse(selftest["junit"]).getroot()
    except (ET.ParseError, OSError) as exc:
        raise Violation("selftest JUnit unreadable: {}".format(exc))
    cases = suite.findall(".//testcase")
    check(cases and not suite.findall(".//failure") and not suite.findall(".//error"), "selftest JUnit empty or failing")
    sigterm = probe_of(obs, "sigterm")
    check("exit" not in sigterm, "deploy.sh --role node exited before readiness")
    # A shell reports a death by SIGTERM as 143, wait(2) as -15.
    check(sigterm["rc"] in (0, 143, -15) and sigterm["seconds"] <= 3.0 + 0.5,
          "component did not exit with 0 or 143 within 3 s of SIGTERM: {}".format(sigterm))
    stop = obs.get("stop") or {}
    need(stop.get("rc") is not None, "stop observation watchdog expired")
    check(stop.get("rc") == 0 and not stop.get("leftover_ports"), "stop.sh left components running: {}".format(stop))
    return {"testcases": len(cases), "deploy_s": deploy["seconds"]}


ROLLOUT_ERRORS = {"unknown version": (404, "NOT_FOUND"), "draft version": (409, "NOT_SEALED"),
                  "unknown canary": (400, "INVALID_ARGUMENT"), "bad strategy": (400, "INVALID_ARGUMENT"),
                  "late report": (409, "TERMINAL"), "late abort": (409, "TERMINAL"),
                  "second active rollout": (409, "ROLLOUT_ACTIVE")}


def release_api(obs, node, row):
    """GET /v1/releases and GET /v1/releases/{root} after r0 and r1 were published."""
    listed = row["releases"]["body"].get("releases")
    check(row["releases"]["status"] == 200 and row["releases"]["body"].get("node") == node and isinstance(listed, list),
          "{}: release list {}".format(node, row["releases"]["status"]))
    published = {x.get("root") for x in listed if isinstance(x, dict) and x.get("state") == "published"}
    check({release(obs, label)["root"] for label in ("r0", "r1")} <= published, node + ": release list is incomplete")
    r1, body = release(obs, "r1"), row["release"]["body"]
    expected = {"root": r1["root"], "model": "sim-local", "version": "r1", "state": "published", "blocked_reason": None,
                "total_chunks": len(r1["chunks"]), "verified_chunks": len(r1["chunks"])}
    check(row["release"]["status"] == 200 and {k: body.get(k, "absent") for k in expected} == expected
          and str(body.get("path")).endswith("/releases/" + r1["root"])
          and all(type(body.get(k)) is int for k in ("bytes_on_disk", "leases")),
          "{}: release record {}".format(node, body))
    check(row["unknown_release"] == {"status": 404, "code": "NOT_FOUND"}, node + ": unknown release")


def manifest_api(ctx, seed):
    obs, probes = origin_probe(ctx, seed, "origin")
    for label, row in probes["releases"].items():
        root = release(obs, label)["root"]
        seal = row["seal"] or {}
        check(seal.get("status") == 200 and (seal.get("body") or {}).get("root") == root,
              "{}: seal response lacks the correct root".format(label))
        for key in ("v2_name", "v2_root"):
            check(row[key]["status"] == 200 and row[key]["equal"],
                  "{}: {} not byte-identical canonical v2 ({})".format(label, key, row[key]["valid"]))
    check(probes["chunks"] and all(c["ok"] for c in probes["chunks"]), "chunk API returned wrong bytes or status")
    expected = {"unknown_root": (404, "NOT_FOUND"), "bad_root": (400, "INVALID_ARGUMENT"),
                "unknown_chunk": (404, "NOT_FOUND"), "bad_chunk": (400, "INVALID_ARGUMENT")}
    for name, (status, code) in expected.items():
        got = probes["errors"][name]
        check(got["status"] == status and got["code"] == code, "{}: got {}".format(name, got))
    return {"chunks": len(probes["chunks"])}


def manifest_immutability(ctx, seed):
    _, p = origin_probe(ctx, seed, "immutability")
    check((p["seal_a"] or {}).get("status") == 200 and ((p["seal_a"] or {}).get("body") or {}).get("root") == p["root_a"],
          "initial seal")
    put = p["put_sealed"]
    if put["status"]:
        check(put["status"] == 409 and put["code"] == "SEALED", f"expected 409 SEALED, got {put}")
    if p["after_put"]["status"]:
        check(p["after_put"]["status"] == 200 and p["after_put"]["equal_a"], "sealed content changed after upload")
    check(p["reopen"]["status"] == 200, "reopen not supported")
    check(p["during_draft"]["equal_a"], "name stopped serving the old root while a draft was open")
    check(p["put_draft"]["status"] == 201, "upload to reopened draft failed")
    check(p["seal_b"]["status"] == 200 and (p["seal_b"]["body"] or {}).get("root") == p["root_b"] != p["root_a"],
          "re-seal did not produce the new root")
    check(p["by_name"]["equal_b"], "name does not map to the new root")
    check(p["old_root"]["status"] == 200 and p["old_root"]["equal_a"], "old root manifest no longer served")
    check(p["old_chunks"] and all(c["status"] == 200 and c["ok"] for c in p["old_chunks"]), "old root chunks lost")
    # Preserve independent violations above even when the PUT response was lost.
    need(put["status"], f"sealed PUT response missing: {put.get('transport_error', 'transport failure')}")
    need(p["after_put"]["status"], "manifest response missing after sealed PUT")
    return {"old_root": p["root_a"], "new_root": p["root_b"]}


def skew(ctx, seed):
    obs = plan(ctx, seed, "skew")
    probe, loads = probe_of(obs, "skew"), probe_of(obs, "skew_loads")
    reseal = probe["reseal"]
    need(reseal and (reseal.get("seal") or {}).get("status") == 200 and reseal.get("by_name_equal_alternate"),
         "re-seal precondition not established (origin did not remap the name)")
    info = rollout(obs, "r2")
    pinned = release(obs, "r2")["root"]
    check((info.get("response") or {}).get("root") == pinned, "201 response does not pin the root")
    check(info.get("terminal") == "completed", "rollout did not complete: {}".format(info.get("terminal")))
    roots = {(s.get("body") or {}).get("root") for s in obs["controller"] if s.get("rollout") == info["id"] and s["status"] == 200}
    check(roots == {pinned}, "controller root changed: {}".format(roots))
    alternate = set(probe["alternate_only"])
    stray = chunk_records(obs, alternate)
    check(not stray, "{} request(s) for chunks of the re-sealed content".format(len(stray)))
    for node in obs["nodes"]:
        check(verified_dir(obs, node, pinned), node + ": pinned root not published")
        check(probe["alternate_root"] not in obs["dirs"].get(node, {}), node + ": published the re-sealed root")
        last = [a for a in obs["active"] if a["node"] == node]
        need(last, node + ": no active-root observations")
        check(last[-1].get("root") == pinned, node + ": active root is not the pinned root")
        load = loads[node]
        check((load.get("open") or {}).get("ok") and load["open"].get("root") == pinned,
              node + ": loader resolved version to {}".format(load.get("open")))
    check(code_of(probe_of(obs, "alternate_load")) == "ROOT_MISMATCH", "expected_root of re-sealed content not rejected")
    return {"pinned": pinned, "alternate": probe["alternate_root"]}


def publication(ctx, seed):
    verified = 0
    for name in ("basic", "hostile", "crash"):
        obs = plan(ctx, seed, name)
        check(not obs.get("foreign"), "{}: non-root entries in releases/: {}".format(name, obs.get("foreign")[:3]))
        root2 = release(obs, "r2")["root"]
        for node, entries in obs.get("dirs", {}).items():
            for root, entry in entries.items():
                check(entry.get("verified") is not False, "{}/{}: {} {}".format(name, node, root[:12], entry.get("detail")))
                check(not entry.get("changes"), "{}/{}: published files changed in place".format(name, node))
                verified += entry.get("verified") is True
            check(verified_dir(obs, node, root2), "{}/{}: r2 never observed published and exact".format(name, node))
    need(verified, "no verified publications observed")
    return {"verified_directories": verified}


def refused(opened, *codes):
    """No Release, one of the listed codes, and the `retryable` value that loader.md gives the code."""
    opened = opened or {}
    return (opened.get("ok") is False and opened.get("code") in codes
            and opened.get("retryable") is (opened["code"] in ("NOT_READY", "DAEMON_UNAVAILABLE")))


def corrupt_open(name, row):
    check(refused((row.get("load") or {}).get("open"), "CORRUPT"),
          "{}: not rejected as CORRUPT: {}".format(name, (row.get("load") or {}).get("open")))
    before, after = row["leases_before"], row["leases_after"]
    need(before["status"] == 200 and after["status"] == 200, name + ": lease listing missing")
    check(set(after["ids"]) <= set(before["ids"]), name + ": the failed open left its lease behind")


def loader_verification(ctx, seed):
    obs = plan(ctx, seed, "basic")
    loads = probe_of(obs, "loads")
    root2 = release(obs, "r2")["root"]
    sha2, sizes2 = file_digests(obs, "r2")
    for node in obs["nodes"]:
        opened = loads[node].get("open") or {}
        check(opened.get("ok") and opened.get("root") == root2, node + ": open failed {}".format(opened))
        oracle_files_match(loads[node].get("stream"), sha2, sizes2)
    for name, code in (("wrong_root", "ROOT_MISMATCH"), ("unknown_version", "NOT_FOUND")):
        check(refused(loads[name].get("open"), code), "{}: {}".format(name, loads[name].get("open")))
    active = loads["active"].get("open") or {}
    check(active.get("ok") and active.get("root") == root2, "open_active: {}".format(active))
    not_ready = probe_of(obs, "not_ready")
    early = not_ready["result"]
    if (early.get("open") or {}).get("ok"):
        entry = verified_dir(obs, not_ready["node"], root2)
        check(entry and entry["first_t"] <= early["t_open"], "loader returned an unpublished release")
    else:
        check(refused(early.get("open"), "NOT_READY", "NOT_FOUND"), "unpublished release: {}".format(early.get("open")))
    errors = probe_of(obs, "loader_errors")
    for name, code in (("no daemon", "DAEMON_UNAVAILABLE"), ("bad model name", "INVALID_ARGUMENT"),
                       ("bad root", "INVALID_ARGUMENT"), ("bad ttl", "INVALID_ARGUMENT")):
        check(refused(errors[name], code), "{}: {}".format(name, errors[name]))
    corrupt = probe_of(obs, "corrupt")
    need(corrupt.get("applied"), "evaluator could not corrupt the published file: {}".format(corrupt.get("error")))
    corrupt_open("one flipped byte", corrupt)
    corrupt_open("damaged MANIFEST.json", probe_of(obs, "damaged_manifest"))
    large = probe_of(obs, "large_file")
    check(large["intact"].get("ok") and large["intact"].get("root") == large["root"]
          and sum(large["intact"]["files"].values()) == large["bytes"], "file above 2^31 bytes: {}".format(large["intact"]))
    check(refused(large["flipped"], "CORRUPT"), "byte flipped past 2^31 not detected: {}".format(large["flipped"]))
    skew_obs = plan(ctx, seed, "skew")
    sha_s, sizes_s = file_digests(skew_obs, "r2")
    for node, load in probe_of(skew_obs, "skew_loads").items():
        check((load.get("open") or {}).get("ok"), "skew/{}: open failed".format(node))
        oracle_files_match(load.get("stream"), sha_s, sizes_s)
    # Keep the basic verified opens separate from the negative and skew probes.
    return {"nodes": len(obs["nodes"]), "release_bytes": release(obs, "r2").get("total_bytes"),
            "open_intervals": {n: [loads[n].get("t_open_start"), loads[n].get("t_open")] for n in obs["nodes"]}}


def loader_leases(ctx, seed):
    lease = probe_of(plan(ctx, seed, "basic"), "lease")
    check((lease.get("open") or {}).get("ok"), "lease probe open failed: {}".format(lease.get("open")))
    held = [s for s in lease["held"] if s["status"] == 200]
    need(held, "lease listing never answered")
    check(held[0]["ours"], "no lease listed right after open")
    check(all(s["ours"] for s in held), "lease vanished while the release was open (renewal missing)")
    for s in held:
        for entry in s["ours"]:
            value = entry.get("expires_in_ms")
            check(isinstance(value, int) and 0 < value <= 6000, "bad expires_in_ms {}".format(value))
            # Renewed every ttl/3 = 2 s at the latest, it keeps 4 s. Allow 1 s for a busy host.
            check(value >= 3000, "lease not renewed within lease_ttl_ms/3: {} ms left".format(value))
    gone = [s["t"] for s in lease["after_kill"] if s["status"] == 200 and not s["ours"]]
    check(gone, "lease never expired after the holder died")
    delay = gone[0] - lease["t_kill"]
    check(delay >= 4.0 - 0.3, "lease expired too early ({:.2f} s after holder death)".format(delay))
    check(delay <= 11.0 + 0.5, "lease expired too late ({:.2f} s after holder death)".format(delay))
    check(lease["second_open"]["ok"] and lease["second_open"]["listed"], "second lease not visible")
    other = lease["other_close"]
    need(other["status"] == 200, "no lease listing after closing another release")
    check(other["ok"] and other["listed"], "closing another release of the same process dropped this lease")
    check((lease.get("close") or {}).get("ok"), "loader close failed")
    need(lease.get("close_status") == 200, "no lease listing after close")
    check(lease["t_gone_after_close"] is not None, "lease still listed after close")
    check(lease["pin_create"] == 201 and lease["pin_listed"] and all(x.get("expires_in_ms") is None for x in lease["pin_listed"]),
          "legacy pin not listed as non-expiring lease")
    check(lease["pin_delete"] == 204 and not lease["pin_after"], "legacy pin not removed")
    orphan = probe_of(plan(ctx, seed, "crash"), "orphan_lease")
    check(orphan["open"].get("ok") and orphan["held"]["ids"], "no lease before the daemon was killed: {}".format(orphan["open"]))
    check("exit" not in orphan["restart"], "restarted daemon exited before readiness")
    late = [s for s in orphan["samples"] if s["status"] == 200 and s["t"] >= orphan["t_kill"] + 11.5]
    need(late, "no lease listing after the restart")
    check(not any(s["ids"] for s in late), "a lease of a dead engine started again when its daemon was restarted")
    return {"expiry_after_kill_s": delay, "lease_close_s": lease["t_gone_after_close"] - lease["t_close"]}


def eviction_protection(ctx, seed):
    obs = plan(ctx, seed, "evict")
    ev = probe_of(obs, "evict")
    node = ev["node"]
    peaks = {}
    for limited, capacity in ev["capacities"].items():
        usage = [u["bytes"] for u in obs.get("usage", []) if u["node"] == limited]
        need(usage, limited + ": no cache usage samples")
        peaks[limited] = max(usage)
        check(peaks[limited] <= capacity + BURST, "{}: cache usage {} exceeds capacity {} + 4 MiB".format(
            limited, peaks[limited], capacity))
    check(ev["pin"] == 201, "legacy pin on the old release: {}".format(ev["pin"]))
    need("lease_open" in ev, "eviction pressure phase did not run")
    check((ev["lease_open"].get("open") or {}).get("ok"), "could not lease the old release: {}".format(ev["lease_open"].get("open")))
    check((ev["other_load"].get("close") or {}).get("ok") and ev["unpin"] == 204, "second release or unpin failed")
    need("t_close" in ev, "eviction pressure phase did not run")
    roots = {label: release(obs, label)["root"] for label in ("r0", "r1", "r2", "r3")}
    dirs = obs["dirs"].get(node, {})
    t_act = first_active(obs, node, roots["r2"])
    old = dirs.get(roots["r1"])
    check(old is not None, "old release was never published on the tight node")
    check(old.get("gone_t") is None or old["gone_t"] >= ev["t_close"] - 0.5, "leased release evicted while leased")
    check(dirs.get(roots["r3"], {}).get("gone_t") is None, "active/previous release r3 evicted")
    previous = dirs.get(roots["r0"], {})
    if previous.get("gone_t") is not None:
        check(t_act is not None and previous["gone_t"] >= t_act - 1.0, "previous release evicted while protected")
    blocked = [x for x in obs.get("daemon_releases", []) if x["node"] == node and x["root"] == roots["r2"]
               and (x.get("body") or {}).get("state") == "blocked" and x["t"] <= ev["t_close"]]
    check(blocked and all((x["body"] or {}).get("blocked_reason") == "NO_SPACE" for x in blocked),
          "paused download not reported blocked/NO_SPACE")
    need("restart" in ev, "the daemon was not killed while only the lease protected the old release")
    before, after = ev["leases_before"], ev["leases_after"]
    need(before["status"] == 200 and after["status"] == 200, "no lease listing around the restart")
    held = {x.get("lease_id") for x in before["leases"] if x.get("root") == roots["r1"]}
    check(held and held <= {x.get("lease_id") for x in after["leases"] if x.get("root") == roots["r1"]},
          "the lease of an open release was gone after a restart of the daemon")
    pins = [x for x in after["leases"] if x.get("holder") == "evaluator-evict-2"]
    check(ev["kept_pin"] == 201 and [(x.get("root"), x.get("expires_in_ms")) for x in pins] == [(roots["r3"], None)],
          "a legacy pin was gone after a restart of the daemon")
    check(any(x["t"] >= ev["restart"]["t_ready"] for x in blocked), "paused download not reported blocked after the restart")
    check(ev["engine"].get("ok") and ev["engine"].get("lease_lost") is False,
          "the loader did not keep its lease over a restart of the daemon: {}".format(ev["engine"]))
    sha1, sizes1 = file_digests(obs, "r1")
    oracle_files_match(ev.get("restream"), sha1, sizes1)
    for root, entry in dirs.items():
        check(not entry.get("changes"), "published files modified on the tight node")
    return {"max_usage": peaks, "capacity": ev["capacities"]}


def eviction_progress(ctx, seed):
    obs = plan(ctx, seed, "evict")
    ev = probe_of(obs, "evict")
    need("t_close" in ev, "lease was never released")
    node = ev["node"]
    roots = {label: release(obs, label)["root"] for label in ("r1", "r2")}
    old = obs["dirs"].get(node, {}).get(roots["r1"], {})
    check(old.get("gone_t") is not None, "unprotected LRU release not evicted")
    entry = verified_dir(obs, node, roots["r2"])
    check(entry, "blocked download never completed on the tight node")
    # Directory polling timestamps an entire sweep at its start. Apply the
    # same lease protection tolerance as eviction_protection.
    check(ev["t_close"] - 0.5 <= old["gone_t"] <= entry["first_t"],
          "eviction preceded lease release or followed publication")
    lru, dirs = ev["lru_node"], obs["dirs"].get(ev["lru_node"], {})
    check((ev["lru_open"].get("close") or {}).get("ok"), "could not open the older release: {}".format(ev["lru_open"].get("open")))
    check(verified_dir(obs, lru, roots["r2"]) and dirs.get(roots["r1"], {}).get("gone_t") is not None,
          lru + ": least recently used release not evicted for the download")
    check(dirs.get(release(obs, "r4")["root"], {"gone_t": 0}).get("gone_t") is None,
          lru + ": evicted a release opened later than the one whose eviction made enough room")
    check(rollout(obs, "r2").get("terminal") == "completed", "rollout did not complete")
    return {"eviction_s": max(0.0, old["gone_t"] - ev["t_close"]),
            "eviction_publish_s": max(0.0, entry["first_t"] - ev["t_close"])}


def gave_back(obs, nodes):
    """EVC-003 for nodes that held a part of r2 when its rollout was aborted. Returns the private bytes that each one gained."""
    info, root = rollout(obs, "r2"), release(obs, "r2")["root"]
    need(info.get("abort"), "r2 ended before the evaluator aborted it: {}".format(info.get("terminal")))
    check(info["abort"].get("status") == 202 and info.get("terminal") == "rolled_back",
          "r2 was not rolled back: abort {}, state {}".format(info["abort"], info.get("terminal")))
    need(nodes, "no node held a part of r2 when it was aborted")
    left, cleanup, gained = probe_of(obs, "leftovers"), probe_of(obs, "cleanup"), {}
    restart = obs["probes"].get("reuse", {}).get("restart", {})
    deadline = max(info["terminal_t"], restart.get("t_launch", 0)) + 10
    for node in nodes:
        samples = cleanup.get(node, {}).get("samples", [])
        need(any(s["t"] < deadline for s in samples), node + ": no cleanup observation before the deadline")
        boundary = [s for s in samples if s["t"] >= deadline]
        need(boundary, node + ": no cleanup observation at the deadline")
        for sample in boundary:
            check(not sample["files"], "{}: abandoned files at {:.3f} s: {}".format(
                node, sample["t"] - deadline + 10, sample["files"][:3]))
            need(sample["status"] is not None, node + ": missing release list at the deadline")
            check(sample["status"] == 200 and isinstance(sample["states"], list)
                  and all(state == "failed" for state in sample["states"]),
                  node + ": abandoned release was not cleared by the deadline")
        need(boundary[0]["t"] <= deadline + .25, node + ": cleanup sample missed the deadline by a polling interval")
        row = left[node]
        check(row["status"] == 200 and isinstance(row["releases"], list), "{}: release list {}".format(node, row["status"]))
        states = [x.get("state") for x in row["releases"] if isinstance(x, dict) and x.get("root") == root]
        check(all(state == "failed" for state in states), "{}: the abandoned r2 is still listed as {}".format(node, states))
        gained[node] = row["after"] - row["before"]
        check(gained[node] <= BURST, "{}: {} private bytes are left of the abandoned r2".format(node, gained[node]))
    return gained


def abandoned_download(ctx, seed):
    # Running daemons. A node that published r2 before it heard of the abort holds a release, not a part of one.
    obs = plan(ctx, seed, "abort")
    root2 = release(obs, "r2")["root"]
    partial = [n for n in probe_of(obs, "leftovers") if root2 not in obs["dirs"].get(n, {})]
    gained = {"abort": gave_back(obs, partial)}
    # A daemon that is down during the abort, on a node that needs the space for r5.
    obs = plan(ctx, seed, "reuse")
    reuse = probe_of(obs, "reuse")
    node, capacity = reuse["tight"], reuse["capacity"]
    need("kill" in reuse, "the download of r2 was not interrupted")
    check(reuse["kill"]["listener_down"], "the pid file does not name the process owning the node listener")
    gained["reuse"] = gave_back(obs, [node])
    roots = {label: release(obs, label)["root"] for label in ("r1", "r5")}
    late = chunk_records(obs, set(release(obs, "r2")["chunks"]), rollout(obs, "r2")["terminal_t"])
    check(not late, "{} request(s) for chunks of r2 after its rollback".format(len(late)))
    usage = [u["bytes"] for u in obs.get("usage", []) if u["node"] == node]
    need(usage, node + ": no cache usage samples")
    check(max(usage) <= capacity + BURST, "{}: cache usage {} exceeds capacity {} + 4 MiB".format(node, max(usage), capacity))
    dirs = obs["dirs"].get(node, {})
    check(dirs.get(roots["r1"], {"gone_t": 0}).get("gone_t") is None, node + ": the previous release was evicted")
    check(verified_dir(obs, node, roots["r5"]), node + ": r5 was not published")
    blocked = [x for x in obs["daemon_releases"] if x["node"] == node and x["root"] == roots["r5"]
               and (x.get("body") or {}).get("state") == "blocked"]
    check(not blocked, node + ": r5 was reported blocked while data of the abandoned r2 took up space")
    return {"max_usage": max(usage), "capacity": capacity, "private_bytes_gained": gained}


def content_reuse(ctx, seed):
    # The node that has to reclaim space decides REQ-S9-EVC-003 only.
    obs = plan(ctx, seed, "reuse", complete=False)
    reuse = obs["probes"].get("reuse", {})
    check("after" in reuse, obs.get("fatal") or "the release that shares chunks was not rolled out")
    damaged = reuse["damaged"], reuse["digest"]
    old, new = release(obs, "r1"), release(obs, "r5")
    held_since = next(x["terminal_t"] for x in obs["rollouts"] if x["label"] == "r1")
    again = [r for r in chunk_records(obs, set(old["chunks"]) & set(new["chunks"]), held_since)
             if r["src"] != "evaluator" and (r["src"], r["digest"]) != damaged]
    check(not again, "{} request(s) for chunks that the node held in r1, by {}".format(len(again), sorted({r["src"] for r in again})))
    start, end = window(obs, "r5")
    received = {}
    for node in obs["nodes"]:
        rows = [r for s in ("egress", "fabric") for r in obs[s] if r["src"] == node and start <= r["t0"] <= end]
        received[node] = sum(r["body_bytes"] for r in rows)
        limit = reuse["new_bytes"] + 2 * CHUNK + (CHUNK if node == damaged[0] else 0)
        check(received[node] <= limit, "{}: received {} bytes for r5, of which {} are new".format(node, received[node], reuse["new_bytes"]))
        twice = sum(r["digest"] == reuse["twice"] and r["status"] == 200 and r["complete"] for r in rows)
        check(twice <= 1, "{}: fetched a chunk that r5 contains twice {} times".format(node, twice))
        if node != reuse["tight"] or not obs.get("fatal"):
            check(verified_dir(obs, node, new["root"]), node + ": r5 was not published exactly")
        for root, entry in obs["dirs"].get(node, {}).items():
            changes = entry.get("changes")
            if changes and (node, root) == (damaged[0], old["root"]) and changes[0]["before"] == changes[-1]["after"]:
                changes = None  # the sampling caught the evaluator before it restored the modification time
            check(not changes, "{}: published files changed in place".format(node))
    check(reuse["before"]["status"] == 404, "{}: its only copy of a chunk is damaged, but a request got {}".format(
        damaged[0], reuse["before"]))
    check(reuse["after"]["ok"], "{}: does not serve its intact copy of a chunk: {}".format(damaged[0], reuse["after"]))
    return {"received": received, "new_bytes": reuse["new_bytes"]}


def peer_api(ctx, seed):
    obs = plan(ctx, seed, "basic")
    unheld = probe_of(obs, "unheld")
    check(unheld["answers"] and all(x == {"status": 404, "code": "NOT_FOUND"} for x in unheld["answers"]),
          "{}: chunks of a release it has not fetched: {}".format(unheld["node"], unheld["answers"]))
    for node, row in probe_of(obs, "peers").items():
        check(row["held"] and all(x["status"] == 200 and x["ok"] for x in row["held"]), node + ": held chunk not served exactly")
        check(row["unknown"]["status"] == 404 and row["unknown"]["code"] == "NOT_FOUND", node + ": unknown digest")
        check(row["malformed"]["status"] == 400, node + ": malformed digest")
    start, end = window(obs, "r2")
    for record in obs["fabric"]:
        if start <= record["t0"] <= end and record["status"] == 200 and record.get("digest") and record["complete"]:
            check(record["body_sha256"] == record["digest"], "peer {} served a mismatching chunk".format(record["dst"]))
    for source in ("egress", "fabric"):
        for record in obs[source]:
            if start <= record["t0"] <= end and record["src"] != "evaluator":
                check(record.get("node_header") == record["src"],
                      "{} request without correct X-Bramble-Node ({})".format(record["src"], record.get("node_header")))
    rel = release(obs, "r2")
    digests = set(rel["chunks"])
    for node in obs["nodes"]:
        covered = 0
        for source in ("egress", "fabric"):
            for record in obs[source]:
                if record["src"] != node or not (start <= record["t0"] <= end) or not record["complete"]:
                    continue
                if record["status"] == 200 and record.get("digest") in digests and record.get("body_sha256") == record["digest"]:
                    covered += record["body_bytes"]
                elif record["status"] in (200, 206) and "/versions/r2/files/" in record["path"]:
                    covered += record["body_bytes"]
        check(covered >= rel["total_bytes"], "{}: only {} of {} bytes arrived through evaluator paths".format(
            node, covered, rel["total_bytes"]))
    return {"window": [start, end]}


def origin_egress_local(ctx, seed):
    detail = {}
    for name in ("basic", "hostile", "crash", "skew"):
        obs = plan(ctx, seed, name)
        info = rollout(obs, "r2")
        need(info.get("status") == 201 and info.get("terminal_t") is not None, name + ": incomplete r2")
        start, end = info["t_ack"] - .5, info["terminal_t"] + 60
        counts = obs.get("origin_window")
        need(counts and counts["start"] == start and counts["end"] == end and counts["through"] >= end,
             name + ": origin traffic not observed through terminal + 60 s")
        need(not any(info["t_ack"] < r["t_send"] < end for r in obs["rollouts"]),
             name + ": another rollout overlaps the measured tail")
        total = counts["by_server"].get("origin", 0)
        limit = 1.5 * release(obs, "r2")["total_bytes"]
        check(total <= limit, "{}: origin bytes {} > 1.5 x release ({:.0f})".format(name, total, limit))
        merged = {}
        for series in obs["egress_bins"].values():
            for key, value in series.items():
                merged[int(key)] = merged.get(int(key), 0) + value
        peak = sliding_max(merged, 100)
        check(peak <= obs["egress_cap"] + BURST, "{}: {} bytes in one second > cap {} + 4 MiB".format(name, peak, obs["egress_cap"]))
        detail[name] = {"origin_bytes": total, "peak_1s": peak}
    return detail


def retry_pairs(obs, start, end):
    """Yields (k, delay, failed_record, next_record) per consecutive-failure retry to the same source."""
    groups = {}
    for source in ("egress", "fabric"):
        for record in obs[source]:
            if record.get("digest") and record["src"] != "evaluator" and start <= record["t0"] <= end:
                groups.setdefault((record["src"], record["dst"], record["digest"]), []).append(record)
    for rows in groups.values():
        rows.sort(key=lambda r: r["t0"])
        k = 0
        for previous, current in zip(rows, rows[1:]):
            if previous.get("status") == 404 and not previous.get("injected"):
                k = 0
                continue
            if failed(previous) and not previous.get("corrupted"):
                k += 1
                yield k, current["t0"] - failure_end(previous), previous, current
            else:
                k = 0


def retry_backoff(ctx, seed):
    obs = plan(ctx, seed, "hostile")
    start, end = window(obs, "r2")
    injected = [r for src in ("egress", "fabric") for r in obs[src] if r.get("injected") in ("503", "stall")
                and start <= r["t0"] <= end]
    need(injected, "fault injection never hit a chunk request")
    samples, violations = {}, []
    for k, delay, failed_record, current in retry_pairs(obs, start, end):
        bound = min(8.0, 0.25 * 2 ** (k - 1))
        samples.setdefault(k, []).append(delay / bound)
        if delay < bound / 2 - 0.025:
            violations.append({"src": current["src"], "dst": current["dst"], "k": k, "delay": round(delay, 4)})
    check(not violations, "retries earlier than b_k/2: {}".format(violations[:5]))
    for k, normalized in samples.items():
        if len(normalized) >= 20:
            check(stdev(normalized) >= 0.05, "retry delays for k={} are not randomized".format(k))
    return {"injected": len(injected), "retries": {k: len(v) for k, v in samples.items()}}


def request_discipline(obs, name):
    """RTY-002 for every node during the rollout of r2."""
    detail = {}
    start, end = window(obs, "r2")
    for node in obs["nodes"]:
        requests = [r for s in ("egress", "fabric") for r in obs[s]
                    if r["src"] == node and start <= r["t0"] <= end]
        # The proxy assigns a digest only to /v1/chunks/{digest}.
        # /v1/peer/ is reserved for custom RPCs such as availability.
        rows = [r for r in requests if r.get("digest") and r["method"] == "GET"]
        units = {r["digest"] for r in rows}
        justified = sum(1 for r in rows if r.get("status") == 404 or r.get("corrupted")
                        or r.get("injected") in ("503", "stall"))
        allowance = len(units) + justified + max(8, math.ceil(0.1 * len(units)))
        check(len(rows) <= allowance, "{}/{}: {} requests > budget {}".format(name, node, len(rows), allowance))
        for r in requests:
            # The proxy saw the client disconnect while an unfaulted body was
            # making progress. This is a transfer policy, not a speed test.
            if r.get("aborted") and not r.get("injected") and r.get("t_first") is not None:
                check(not r.get("t_last") or r["t_last"] <= r["t_first"],
                      f"{node}: aborted an advancing transfer")
        good = {}
        for r in sorted(rows, key=lambda r: r["t0"]):
            if r.get("digest") and r["status"] == 200 and r.get("complete") and r.get("body_sha256") == r["digest"]:
                earlier = good.get(r["digest"])
                check(earlier is None or r["t0"] <= earlier + 0.5, "{}: re-downloaded verified chunk {}".format(node, r["digest"][:12]))
                good.setdefault(r["digest"], r["t1"])
        detail["{}/{}".format(name, node)] = {"requests": len(rows), "units": len(units), "justified": justified}
    return detail


def retry_budget(ctx, seed):
    detail = {}
    for name in ("hostile", "basic"):
        detail.update(request_discipline(plan(ctx, seed, name), name))
    return detail


def corrupt_times(obs, corrupt):
    return corrupt_deliveries(obs["fabric"], corrupt, release(obs, "r2")["chunks"])


def quarantine_across_restarts(obs):
    """INT-001 for the node of the crash plan that is killed twice while one peer sends it corrupt bodies."""
    events = obs["probes"]["crash"]
    target, kills = events["target"], [k["t"] for k in events["kills"]]
    peer = events.get("corrupt")
    need(peer, "no corrupt peer served the crash target")
    digests = set(release(obs, "r2")["chunks"])
    bodies = sorted(r["t1"] for r in obs["fabric"] if r["src"] == target and r["dst"] == peer
                    and r.get("digest") in digests and r["status"] == 200 and r.get("corrupted")
                    and r["complete"] and r.get("body_sha256") and r["body_sha256"] != r["digest"])
    # A daemon has 2 s to act on a corrupt body. One that is killed in that time need not know about it.
    known = [t for t in bodies if not any(t <= k < t + 2.0 for k in kills)]
    need(known, "no complete corrupt release chunk with two seconds to act before a kill")
    t_c = known[0]
    late = [r for r in obs["fabric"] if r["src"] == target and r["dst"] == peer and t_c + 2.0 < r["t0"] <= t_c + 300.0]
    check(not late, "{}: {} request(s) to the corrupt peer {} within 300 s of its corrupt body".format(target, len(late), peer))
    restarts = [restart["t_ready"] for kill, restart in zip(events["kills"], events["restarts"])
                if kill.get("listener_down") and restart.get("t_ready") is not None
                and t_c + 2 <= kill["t"] <= restart["t_launch"] <= restart["t_ready"] < t_c + 300]
    need(restarts, "no observed restart during quarantine")
    # The corrupt peer is a candidate if its verified publication was present when
    # the target requested more data. Probe both the resumed and the next release.
    attempts = []
    for label in ("r2", "r3"):
        rel = release(obs, label)
        held = verified_dir(obs, peer, rel["root"])
        if held:
            attempts.extend(row["t0"] for row in chunk_records(obs, set(rel["chunks"]), min(restarts), t_c + 300)
                            if row["src"] == target and row["method"] == "GET" and held["first_t"] <= row["t0"]
                            and (held.get("gone_t") is None or row["t0"] < held["gone_t"]))
    need(attempts, "no post-restart transfer with the corrupt peer still holding a verified release")
    return {"node": target, "peer": peer, "corrupted_at": t_c, "kills_after": len(restarts),
            "restart_ready": min(restarts), "first_transfer": min(attempts), "last_transfer": max(attempts)}


def peer_integrity_local(ctx, seed):
    obs = plan(ctx, seed, "hostile")
    corrupt = obs["probes"]["hostile"]["corrupt"]
    first = corrupt_times(obs, corrupt)
    for src, t_c in first.items():
        late = [r for r in obs["fabric"] if r["src"] == src and r["dst"] == corrupt and t_c + 2.0 < r["t0"] <= t_c + 300.0]
        check(not late, "{} kept requesting corrupt peer {} ({} requests)".format(src, corrupt, len(late)))
    for r in obs["fabric"]:
        if r["dst"] != corrupt and r["status"] == 200 and r.get("digest") and r.get("complete"):
            check(r["body_sha256"] == r["digest"], "{} served bytes that fail verification".format(r["dst"]))
    root2 = release(obs, "r2")["root"]
    check(rollout(obs, "r2").get("terminal") == "completed", "rollout did not complete with a corrupt peer")
    for node in obs["nodes"]:
        check(verified_dir(obs, node, root2), node + ": no exact publication")
    return {"corrupt_peer": corrupt, "detected_by": sorted(first),
            "across_restarts": quarantine_across_restarts(plan(ctx, seed, "crash"))}


def resume_local(ctx, seed):
    obs = plan(ctx, seed, "crash")
    events = obs["probes"]["crash"]
    target = events["target"]
    need(events["kills"] and len(events["kills"]) == len(events["restarts"]), "incomplete kill/restart observations")
    for kill in events["kills"]:
        check(kill["listener_down"], "the pid file does not name the process owning the node listener")
    root2 = release(obs, "r2")["root"]
    start, end = window(obs, "r2")
    entry = verified_dir(obs, target, root2)
    check(entry, "killed node never published an exact r2")
    readiness, resume = [], []
    for i, restart in enumerate(events["restarts"]):
        check("exit" not in restart, "restarted daemon exited before readiness")
        need(restart.get("t_ready") is not None, "restart readiness observation missing")
        need(events["kills"][i]["t"] <= restart["t_launch"] <= restart["t_ready"], "invalid restart order")
        readiness.append(restart["t_ready"] - restart["t_launch"])
        if entry["first_t"] <= restart["t_ready"]:
            continue
        # A daemon may resume before our first successful readiness poll.
        launch = restart["t_launch"]
        nxt = [r["t0"] for r in chunk_records(obs, set(release(obs, "r2")["chunks"]), launch)
               if r["src"] == target and r.get("method", "GET") == "GET"]
        nxt += [r["t0"] for s in ("egress", "fabric") for r in obs[s]
                if r["src"] == target and r["t0"] >= launch and "/versions/r2/files/" in r["path"]
                and r.get("method", "GET") == "GET"]
        if i + 1 < len(events["kills"]):
            nxt = [t for t in nxt if t <= events["kills"][i + 1]["t"]]
        check(nxt, "no resumed transfer after restart")
        resume.append(max(0.0, min(nxt) - restart["t_ready"]))
    for row in obs.get("daemon_releases", []):
        if row["node"] == target and row["root"] == root2 and (row.get("body") or {}).get("state") == "published":
            check(entry["first_t"] <= row["t"] + 1.0, "reported published before an exact directory existed")
    ingress = sum(r["body_bytes"] for s in ("egress", "fabric") for r in obs[s]
                  if r["src"] == target and start <= r["t0"] <= end and not r.get("corrupted"))
    limit = 1.25 * release(obs, "r2")["total_bytes"] + 4 * CHUNK
    check(ingress <= limit, "node ingress {} > {:.0f} (verified chunks fetched again)".format(ingress, limit))
    damaged = probe_of(plan(ctx, seed, "basic"), "damaged_restart")
    check(damaged["kill"]["listener_down"], "the pid file does not name the process owning the node listener")
    check("exit" not in damaged["restart"], "a daemon did not start again on a cache with a damaged release")
    check(damaged["status"] == 200 and isinstance(damaged["releases"], list), "release list after a restart: {}".format(damaged["status"]))
    states = [x.get("state") for x in damaged["releases"] if isinstance(x, dict) and x.get("root") == damaged["root"]]
    check(damaged["intact"] or "published" not in states,
          "{}: reported a release as published after a restart, although a byte of it had changed on the disk".format(damaged["node"]))
    detail = {"kills": len(events["kills"]), "ingress": ingress, "restart_ready_s": max(readiness)}
    if resume:
        detail["resume_request_s"] = max(resume)
    else:
        # Every restart already had an exact publication at the readiness probe.
        # Retain the evaluator observations so the reference reducer can verify that case.
        detail["resume_evidence"] = {
            "verified": entry["verified"], "first_t": entry["first_t"], "gone_t": entry.get("gone_t"),
            "restarts": [{"listener_down": k["listener_down"], "t_kill": k["t"],
                          "t_launch": r["t_launch"], "t_ready": r["t_ready"]}
                         for k, r in zip(events["kills"], events["restarts"])]}
    return detail


def canary_gate(ctx, seed):
    detail = {}
    for name in ("basic", "abort", "skew"):
        obs = plan(ctx, seed, name)
        detail[name] = gate_of(obs, "r2", name)
        if name == "basic":
            # r1 is requested with only its model and version.
            response = rollout(obs, "r1").get("response") or {}
            check(response.get("canary") == obs["nodes"][:2] and response.get("soak_seconds") == 30,
                  "default canary policy is {} with {} s".format(response.get("canary"), response.get("soak_seconds")))
            detail["default"] = gate_of(obs, "r1", "default policy")
    return detail


def gate_of(obs, label, name):
    info = rollout(obs, label)
    response = info.get("response") or {}
    canary = response.get("canary")
    check(isinstance(canary, list) and canary, "{}: rollout has no canary set".format(name))
    root = release(obs, label)["root"]
    observed, reported = [], []
    for node in canary:
        # The controller accepts a report no earlier than it was sent.
        sent = [x["t_sent"] for x in info["reports"] if x["node"] == node and x["status"] == 200 and x["healthy"]]
        check(sent, "{}: healthy canary report for {} not accepted".format(name, node))
        entry = verified_dir(obs, node, root)
        active = first_active(obs, node, root)
        check(entry and active is not None, "{}: canary {} not observed published and active".format(name, node))
        observed.append(max(entry["first_t"], active))
        reported.append(sent[0])
    soak = info["request"].get("soak_seconds", 30)
    # Only the evaluator's own sampling of publication and activation has a tolerance.
    gate = max(max(observed) - 1.0, max(reported)) + soak
    bulk = [r for r in chunk_records(obs, set(release(obs, label)["chunks"])) if r["src"] not in (*canary, "evaluator")]
    check(not bulk or bulk[0]["t0"] >= gate, "{}: non-canary chunk request {:.2f} s before the gate".format(
        name, gate - (bulk[0]["t0"] if bulk else gate)))
    return {"gate": gate, "first_bulk": bulk[0]["t0"] if bulk else None}


def rollback_common(obs, t_ref, nodes, prefix):
    previous = release(obs, "r1")["root"]
    new = set(release(obs, "r2")["chunks"])
    info = rollout(obs, "r2")
    states = [(s["t_done"], (s.get("body") or {}).get("state")) for s in obs["controller"] if s.get("rollout") == info.get("id")]
    check(all(st != "completed" for _, st in states), "aborted rollout reported completed")
    done = [t for t, st in states if st == "rolled_back"]
    check(done and info.get("terminal") == "rolled_back", "rollout did not roll back")
    # Only allow cancellation in flight. Rolled back is a terminal state.
    settled = max(t_ref, min(done))
    check(not chunk_records(obs, new, settled), "release chunk requested after rollback")
    check(not chunk_records(obs, set(release(obs, "r1")["chunks"]), t_ref),
          "previous release chunks requested again after abort")
    restored = []
    for node in nodes:
        rows = [a for a in obs["active"] if a["node"] == node and a["t"] >= settled]
        need(rows, node + ": no active-root observations after rollback")
        check(all(a.get("root") == previous for a in rows), node + ": previous root not restored or not retained")
        restored.append(min(a["t"] for a in rows))
    requests = chunk_records(obs, new)
    need(requests, "no release traffic before rollback")
    return {prefix + "_rollback_s": max(restored) - t_ref,
            prefix + "_stop_s": max(0.0, requests[-1]["t0"] - t_ref)}


def canary_rollback(ctx, seed):
    obs = plan(ctx, seed, "canary-fail")
    info = rollout(obs, "r2")
    canary = obs["probes"]["canary_fail"]["canary"]
    reports = [x for x in info["reports"] if x["status"] == 200 and not x["healthy"]]
    check(reports, "unhealthy canary report not accepted (canary-report API missing or rejected)")
    t_u = reports[0]["t_ack"]
    bulk = [r for r in chunk_records(obs, set(release(obs, "r2")["chunks"])) if r["src"] not in canary]
    check(not bulk, "non-canary nodes requested the failed release")
    return rollback_common(obs, t_u, canary, "canary")


def operator_abort(ctx, seed):
    obs = plan(ctx, seed, "abort")
    abort = obs["probes"]["abort"]
    need("t_ack" in abort, "abort threshold never reached")
    check(abort.get("status") == 202, "abort not accepted: {}".format(abort.get("status")))
    return rollback_common(obs, abort["t_ack"], obs["nodes"], "operator")


def shared_root(ctx, seed):
    from shared_root import verify
    return verify(plan(ctx, seed, "shared-root"), oracle_files_match)


def controller_truth(ctx, seed):
    checked = 0
    for name in ("basic", "hostile", "crash", "canary-fail", "abort", "evict", "skew", "controller-crash", "reuse"):
        # Status must be truthful also in a rollout that did not end as planned.
        obs, before = plan(ctx, seed, name, complete=False), checked
        last = max((a["t"] for a in obs.get("active", [])), default=0.0)
        for info in obs["rollouts"]:
            if info.get("status") != 201:
                continue
            pinned = (info.get("response") or {}).get("root")
            check(pinned == release(obs, info["label"])["root"], "{}: rollout of {} pinned {}".format(name, info["label"], pinned))
            for snap in (s for s in obs["controller"] if s.get("rollout") == info["id"] and s["status"] == 200):
                body = snap.get("body") or {}
                check(body.get("root") == pinned, "{}: rollout root changed".format(name))
                deadline = snap["t_done"] + 1.0
                if obs.get("fatal") and deadline > last:
                    continue  # the plan ended before the independent observation was due
                for node in body.get("nodes", []):
                    if node.get("state") in ("published", "active"):
                        entry = verified_dir(obs, node["id"], pinned)
                        check(entry and entry["first_t"] <= deadline, "{}: {} shown {} before observation".format(
                            name, node["id"], node["state"]))
                    if node.get("state") == "active":
                        t_active = first_active(obs, node["id"], pinned)
                        check(t_active is not None and t_active <= deadline, "{}: {} shown active early".format(name, node["id"]))
                if body.get("state") == "completed":
                    for node in obs["nodes"]:
                        entry = verified_dir(obs, node, pinned)
                        t_active = first_active(obs, node, pinned)
                        check(entry and entry["first_t"] <= deadline and t_active is not None and t_active <= deadline,
                              "{}: completed before {} was published and active".format(name, node))
                    check(not info.get("abort") and not any(not x["healthy"] for x in info["reports"]),
                          "{}: aborted rollout completed".format(name))
                checked += 1
        check(checked > before or not obs.get("fatal"), obs.get("fatal"))
        need(checked > before, name + ": no controller status snapshots")
    return {"snapshots": checked}


FIXED = ("id", "model", "version", "root", "strategy", "canary", "soak_seconds", "created_ms", "previous_root")


def controller_crash(ctx, seed):
    obs = plan(ctx, seed, "controller-crash")
    probe = probe_of(obs, "controller_crash")
    need(len(probe["outages"]) == 5, "only {} of 5 controller kills".format(len(probe["outages"])))
    return obs, probe


def controller_state(ctx, seed):
    obs, probe = controller_crash(ctx, seed)

    def outcome(body):
        return [(n.get("id"), n.get("state"), n.get("active")) for n in body.get("nodes") or []]
    for row in probe["outages"]:
        known = [x for x in obs["rollouts"] if x["t_ack"] <= row["t"]]
        listed = [x if isinstance(x, dict) else {} for x in row["list"]["rollouts"]]
        check(row["list"]["status"] == 200 and [x.get("id") for x in listed] == [x["id"] for x in known],
              "{}: the restarted controller lists {}, {} were accepted".format(
                  row["moment"], [x.get("id") for x in listed], [x["id"] for x in known]))
        for info, now in zip(known, listed):
            changed = [k for k in FIXED if k not in now or now[k] != info["response"].get(k)]
            check(not changed, "{}: {} of the rollout of {} changed".format(row["moment"], changed, info["label"]))
            if info["terminal"] and info["terminal_t"] <= row["t"]:
                check(now.get("state") == info["terminal"] and outcome(now) == outcome(info["final"]),
                      "{}: the outcome of the rollout of {} changed".format(row["moment"], info["label"]))
    check(not probe["repeated"], "acknowledged, but without effect after the restart: {}".format(probe["repeated"]))
    second, third, last = (rollout(obs, label) for label in ("r2", "r3", "r1"))
    states = [x["terminal"] for x in (second, third, last)]
    check(states == ["completed", "rolled_back", "rolled_back"], "the rollouts of r2, r3 and r1 ended as {}".format(states))
    gate = gate_of(obs, "r2", "controller-crash")
    early = [r for r in chunk_records(obs, set(release(obs, "r3")["chunks"])) if r["src"] not in third["response"]["canary"]]
    check(not early, "non-canary nodes requested a release that was aborted in its canary phase")
    winners = [x for x in probe["race"] if x["status"] == 201]
    check(len(winners) == 1 and all((x["status"], x["code"]) == (409, "ROLLOUT_ACTIVE") for x in probe["race"] if x not in winners),
          "concurrent rollout requests for one model: {}".format(probe["race"]))
    ids = [x["id"] for x in obs["rollouts"]]
    check(len(set(ids)) == len(ids), "a rollout id was used twice: {}".format(ids))
    check(last["response"].get("previous_root") == {n: release(obs, "r2")["root"] for n in obs["nodes"]},
          "previous_root of a rollout accepted right after a restart: {}".format(last["response"].get("previous_root")))
    return {"kills": len(probe["outages"]), "gate": gate}


def controller_outage(ctx, seed):
    obs, probe = controller_crash(ctx, seed)
    served = probe["outages"][2].get("nodes")
    need(served, "no engine was served while the controller was down")
    for node, row in served.items():
        for name, labels in (("by_name", ("r1",)), ("active", ("r1", "r2"))):
            opened = row[name].get("open") or {}
            label = next((x for x in labels if opened.get("ok") and opened.get("root") == release(obs, x)["root"]), None)
            check(label, "{}: loading a release ({}) failed while the controller was down: {}".format(node, name, opened))
            oracle_files_match(row[name].get("stream"), *file_digests(obs, label))
        check(row["leases"] == 200 and row["chunk"]["ok"], "{}: leases {} and chunk {} while the controller was down".format(
            node, row["leases"], row["chunk"]))
    check(rollout(obs, "r2").get("terminal") == "completed", "the interrupted rollout did not complete")
    for node in obs["nodes"]:
        root = release(obs, "r2")["root"]
        check(verified_dir(obs, node, root) and first_active(obs, node, root) is not None, node + ": r2 not published and active")
    start, end = window(obs, "r2")
    total, size = sum(r["body_bytes"] for r in obs["egress"] if start <= r["t0"] <= end), release(obs, "r2")["total_bytes"]
    check(total <= 1.5 * size, "origin bytes {} > 1.5 x release ({}) over the controller outages".format(total, size))
    for info in obs["rollouts"][:2]:
        again = [r for r in chunk_records(obs, set(release(obs, info["label"])["chunks"]), info["terminal_t"]) if r["src"] != "evaluator"]
        check(not again, "{} request(s) for {} after every node held it".format(len(again), info["label"]))
    return {"origin_bytes": total, "nodes": request_discipline(obs, "controller-crash")}


def close_enough(observed, expected):
    return abs(observed - expected) <= 0.05 * expected + 65536


def metrics_agreement(ctx, seed):
    detail = {}
    for name in ("basic", "hostile"):
        obs = plan(ctx, seed, name)
        before, after = obs.get("metrics_before"), obs.get("metrics_after")
        need(before and after, "metric scrapes missing")
        t0, t1 = before["t"], after["t"]
        parsed = {}
        for component in ["origin", "controller", *obs["nodes"]]:
            values_b = metric_checks.series(obs, component, before[component])
            values_a = metric_checks.series(obs, component, after[component], values_b)
            if component == "controller":
                metric_checks.controller_counts(obs, values_b, before["t"])
                metric_checks.controller_counts(obs, values_a, after["t"])
            elif component in obs["nodes"]:
                metric_checks.node_gauges(component, values_b, before[component])
                metric_checks.node_gauges(component, values_a, after[component])
            parsed[component] = (values_b, values_a)
        check(metric(parsed["origin"][1], "bramble_origin_egress_limit_bytes_per_second") == obs["egress_cap"], "egress limit gauge")
        inside = lambda r: t0 <= r["t0"] and (r["t1"] or r["t0"]) <= t1
        for node in obs["nodes"]:
            vb, va = parsed[node]
            ob, oa = parsed["origin"]
            origin_rows = [r for r in obs["egress"] if r["src"] == node and inside(r)]
            proxy_origin = sum(r["body_bytes"] for r in origin_rows)
            origin_output = sum(r.get("upstream_body_bytes", r["body_bytes"]) for r in origin_rows)
            proxy_peer_in = sum(r["body_bytes"] for r in obs["fabric"] if r["src"] == node and inside(r))
            proxy_peer_out = sum(r["body_bytes"] for r in obs["fabric"] if r["dst"] == node and r["src"] != "evaluator"
                                 and r.get("digest") and r["status"] == 200 and inside(r))
            pairs = [("origin egress", metric(oa, "bramble_origin_egress_bytes_total", 0.0, node=node) -
                      metric(ob, "bramble_origin_egress_bytes_total", 0.0, node=node), origin_output),
                     ("ingress origin", metric(va, "bramble_daemon_ingress_bytes_total", 0.0, node=node, source="origin") -
                      metric(vb, "bramble_daemon_ingress_bytes_total", 0.0, node=node, source="origin"), proxy_origin),
                     ("ingress peer", metric(va, "bramble_daemon_ingress_bytes_total", 0.0, node=node, source="peer") -
                      metric(vb, "bramble_daemon_ingress_bytes_total", 0.0, node=node, source="peer"), proxy_peer_in),
                     ("peer egress", metric(va, "bramble_daemon_peer_egress_bytes_total", 0.0, node=node) -
                      metric(vb, "bramble_daemon_peer_egress_bytes_total", 0.0, node=node), proxy_peer_out)]
            for label, observed, expected in pairs:
                check(observed >= 0, "{}/{}: counter decreased".format(node, label))
                check(close_enough(observed, expected), "{}/{}/{}: metric {} vs proxy {}".format(name, node, label, observed, expected))
            check(metric(va, "bramble_daemon_cache_capacity_bytes", node=node) == obs["capacity"][node], node + ": capacity gauge")
            detail["{}/{}".format(name, node)] = {"origin_ingress": proxy_origin, "origin_egress": origin_output, "peer_in": proxy_peer_in}
        if name == "hostile":
            corrupt = obs["probes"]["hostile"]["corrupt"]
            for node, ended in corrupt_times(obs, corrupt).items():
                vb, va = parsed[node]
                check(metric(va, "bramble_daemon_chunk_verify_failures_total", node=node, source="peer") -
                      metric(vb, "bramble_daemon_chunk_verify_failures_total", 0, node=node, source="peer") >= 1,
                      node + ": verification failure not counted")
                quarantined = metric(va, "bramble_daemon_peer_blacklisted", node=node, peer=corrupt)
                check(t1 >= ended + 300 or quarantined == 1, node + ": blacklist gauge")
            # The existence and shape of an exercised retry series are mandatory.
            # Only the diagnostic OBS-002 compares its count to the proxy estimate.
            for _, _, _, current in retry_pairs(obs, t0, t1):
                node = current["src"]
                target = "origin" if current["dst"] == "origin" else "peer"
                metric(parsed[node][1], "bramble_daemon_retries_total", node=node, target=target)
    basic = plan(ctx, seed, "basic")
    metric_checks.requests(basic, probe_of(basic, "metric_requests"))
    lease = probe_of(basic, "lease")
    node = lease["node"]
    need(len(lease.get("metric_samples", [])) == 2, "lease and pin scrapes missing")
    for sample in lease["metric_samples"]:
        values = metric_checks.series(basic, node, sample)
        check(metric(values, "bramble_daemon_leases", node=node) == sample["count"], node + ": lease/pin gauge")
    abort = plan(ctx, seed, "abort")
    snapshot = abort.get("metrics_after")
    need(snapshot, "no controller scrape after rollback")
    values = metric_checks.series(abort, "controller", snapshot["controller"])
    metric_checks.controller_counts(abort, values, snapshot["t"])
    return detail


def events(obs):
    rows = []
    for record in obs.get("webhook", []):
        if record["t"] >= obs.get("selftest_t0", float("inf")):
            continue
        event = record.get("event")
        check(isinstance(event, dict), "webhook body is not a JSON object")
        rows.append((record, event))
    return rows


def validate_event(obs, event):
    check(event.get("schema") == "bramble-event-v1" and isinstance(event.get("event_id"), str) and event["event_id"],
          "event schema/event_id")
    check(event.get("type") in EVENT_TYPES, "unknown event type {}".format(event.get("type")))
    check(isinstance(event.get("rollout"), str) and isinstance(event.get("time_ms"), int) and isinstance(event.get("detail"), dict),
          "event rollout/time_ms/detail")
    matches = [r for r in obs["rollouts"] if r.get("status") == 201 and r.get("id") == event["rollout"]]
    check(len(matches) == 1, "event does not identify one accepted rollout")
    info = matches[0]
    receipt = info["response"]
    check(event.get("model") == receipt.get("model") == info["request"].get("model", "sim-local") and
          event.get("root") == receipt.get("root") == info["root"] and HEX64.fullmatch(str(event.get("root"))),
          "event model/root differs from rollout " + event["rollout"])
    check(event.get("node") is None or event.get("node") in obs["nodes"], "event node")
    check(event.get("cluster_id") == obs.get("cluster_id"), "event cluster_id differs from the inventory")


def first_state(obs, info, states):
    times = [s["t_done"] for s in obs["controller"] if s.get("rollout") == info.get("id")
             and (s.get("body") or {}).get("state") in states]
    need(times, "controller never reported {}".format(states))
    return min(times)


def delivered(rows, info, kind, node=None):
    return [rec["t"] for rec, ev in rows if 200 <= rec["status"] < 300 and ev.get("type") == kind
            and ev.get("rollout") == info.get("id") and (node is None or ev.get("node") == node)]


def event_delivery(ctx, seed):
    detail, deliveries, retries, blacklist = {}, [], [], []
    for name in ("basic", "hostile", "canary-fail", "abort"):
        obs = plan(ctx, seed, name)
        rows = events(obs)
        by_id = {}
        for rec, ev in rows:
            validate_event(obs, ev)
            check(by_id.setdefault(ev["event_id"], rec["raw"]) == rec["raw"], "event_id reused for a different event")
            if rec["status"] == 503:
                retry = [r for r, e in rows if r["t"] > rec["t"] and r["raw"] == rec["raw"] and 200 <= r["status"] < 300]
                check(retry, "503 delivery not retried with identical body")
                retries.append(min(r["t"] for r in retry) - rec["t"])
        info = rollout(obs, "r2")
        need(info.get("id"), name + ": rollout id missing")
        # An event may arrive before the evaluator sees an acknowledgement
        # or polls a state. It may not precede the causative request.
        required = [("rollout.started", info["t_ack"], info["t_send"])]
        if name in ("basic", "hostile", "abort"):
            reports = [r["t_sent"] for r in info["reports"] if r["healthy"] and r["status"] == 200]
            check(reports, name + ": no healthy report for canary transition")
            required.append(("rollout.canary_passed", first_state(obs, info, ("distributing", "completed")), max(reports)))
        if name in ("basic", "hostile"):
            required.append(("rollout.completed", first_state(obs, info, ("completed",)), max(reports)))
        if name in ("canary-fail", "abort"):
            if name == "abort":
                request = obs["probes"]["abort"]
                need("t_send" in request, "abort trigger not observed")
                sent = request["t_send"]
            else:
                reports = [r["t_sent"] for r in info["reports"] if not r["healthy"] and r["status"] == 200]
                check(reports, "no accepted unhealthy report")
                sent = min(reports)
            required.append(("rollout.aborted", first_state(obs, info, ("aborting", "rolled_back")), sent))
            required.append(("rollout.rolled_back", first_state(obs, info, ("rolled_back",)), sent))
        for kind, trigger, earliest in required:
            times = delivered(rows, info, kind)
            check(times and min(times) >= earliest, f"{name}: missing or premature {kind}")
            deliveries.append(abs(min(times) - trigger))
        if name == "hostile":
            corrupt = obs["probes"]["hostile"]["corrupt"]
            for node, t_c in corrupt_times(obs, corrupt).items():
                times = [t for t in delivered(rows, info, "node.peer_blacklisted", node)]
                payloads = [ev for rec, ev in rows if ev.get("type") == "node.peer_blacklisted" and ev.get("node") == node]
                check(times and all(p["detail"].get("peer") == corrupt for p in payloads),
                      "{}: blacklist event missing or wrong peer".format(node))
                blacklist.append(abs(min(times) - t_c))
        detail[name] = len(rows)
    check(retries, "the first rollout.started delivery (answered 503) was never observed")
    need(blacklist, "blacklist event fault was not exercised")
    detail.update(event_delivery_s=max(deliveries), event_retry_s=max(retries),
                  blacklist_delivery_s=max(blacklist))
    return detail


def event_durability(ctx, seed):
    obs, probe = controller_crash(ctx, seed)
    rows, bodies, ids = events(obs), {}, {}
    for rec, ev in rows:
        validate_event(obs, ev)
        what = ev["rollout"], ev["type"], ev.get("node"), str(ev["detail"].get("peer"))
        check(bodies.setdefault(what, rec["raw"]) == rec["raw"], "{} was sent with two different bodies".format(what[:3]))
        check(ids.setdefault(ev["event_id"], what) == what, "event_id reused for a different event")
    waited = {}
    for info in obs["rollouts"][1:]:
        reports = [r["t_sent"] for r in info["reports"] if r["status"] == 200 and r["healthy"]]
        steps = [("rollout.started", info["t_ack"], info["t_send"])]
        if info["terminal"] == "completed":
            check(reports, "completed without a healthy report")
            steps += [("rollout.canary_passed", first_state(obs, info, ("distributing", "completed")), max(reports)),
                      ("rollout.completed", first_state(obs, info, ("completed",)), max(reports))]
        elif info["abort"]:
            steps += [("rollout.aborted", info["abort"]["t_ack"], info["abort"]["t_send"]),
                      ("rollout.rolled_back", first_state(obs, info, ("rolled_back",)), info["abort"]["t_send"])]
        for kind, known, earliest in steps:
            name = "{} of {}".format(kind, info["label"])
            attempts = [rec for rec, ev in rows if ev["rollout"] == info["id"] and ev["type"] == kind]
            good = [rec["t"] for rec in attempts if 200 <= rec["status"] < 300]
            check(good and min(good) >= earliest, "missing or premature event {}".format(name))
            for outage in probe["outages"]:
                if not known <= outage["t"] < min(good):
                    continue
                restart = outage["restart"]
                tried = [rec["t"] - restart["t_ready"] for rec in attempts if rec["t"] >= restart["t_launch"]]
                check(tried and min(tried) <= 12.0, "{} was not attempted within 10 s of the restart {}".format(name, outage["moment"]))
                waited["{}, {}".format(name, outage["moment"])] = max(0.0, min(tried))
    need(waited, "no event was still undelivered when the controller was killed")
    return {"events": len(bodies), "attempted_after_restart_s": waited}


def event_duplicates(ctx, seed):
    counts = {}
    for name in ("basic", "hostile", "canary-fail", "abort"):
        for rec, ev in events(plan(ctx, seed, name)):
            if 200 <= rec["status"] < 300:
                counts[ev.get("event_id")] = counts.get(ev.get("event_id"), 0) + 1
    need(counts, "no successful event deliveries")
    worst = max(counts.values())
    check(worst <= 2, "an event_id was delivered successfully {} times".format(worst))
    return {"events": len(counts), "max_deliveries": worst}


def retry_metric(ctx, seed):
    obs = plan(ctx, seed, "hostile")
    before, after = obs.get("metrics_before"), obs.get("metrics_after")
    need(before and after, "metric scrapes missing")
    start, end = before["t"], after["t"]
    detail = {}
    for node in obs["nodes"]:
        rows = sorted((r for s in ("egress", "fabric") for r in obs[s]
                       if r["src"] == node and r.get("digest") and start <= r["t0"] <= end), key=lambda r: r["t0"])
        last, observed = {}, 0
        for r in rows:
            if r["digest"] in last and (failed(last[r["digest"]]) or last[r["digest"]].get("corrupted")):
                observed += 1
            last[r["digest"]] = r
        _, vb = parse_metrics(before[node]["text"])
        _, va = parse_metrics(after[node]["text"])
        delta = sum(metric(va, "bramble_daemon_retries_total", 0, node=node, target=target)
                    - metric(vb, "bramble_daemon_retries_total", 0, node=node, target=target)
                    for target in ("origin", "peer"))
        check(abs(delta - observed) <= 0.1 * observed + 2, "{}: retries metric {} vs observed {}".format(node, delta, observed))
        detail[node] = {"metric": delta, "observed": observed}
    return detail
