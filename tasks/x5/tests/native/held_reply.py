# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Bind a completed but undelivered sample to the device, kill and same-region retries."""
from collections import Counter
import json

from common import REGIONS, coverage, need, require, rows
from serving import check_integrity, device_regions, sequences_by_tag, verify_outputs


def verify_logs(e, c):
    """Without the complete sealed streams an absence of work would prove nothing."""
    devices = device_regions(c)
    coverage(all(list(devices.values()).count(region) == 2 for region in REGIONS), "missing recovery device")
    ready = {entry["uid"]: entry["ready_ns"] for entry in rows(c, "device-ready")}
    coverage(ready.keys() == devices.keys(), "missing relay readiness")
    tags = {r["tenant"] + "/" + r["id"] for r in rows(c, "requests") if r["kind"] in ("crash", "held-reply")}
    native, relayed = Counter(), Counter()
    for device in rows(c, "devices"):
        status = need(device, "log_status")
        coverage(status["healthy"] and int(status["records_dropped_total"]) == 0
                 and device["rotation"]["status"]["code"] == "OK", "incomplete device log")
        for line in e.bytes(need(device, "relay_log")).splitlines():
            event = json.loads(line)
            if event["tag"] in tags:
                relayed[device["uid"], json.dumps(event, sort_keys=True)] += 1
    for sequence in rows(c, "device_sequences"):
        uid = sequence["device"]
        coverage(devices.get(uid) == sequence["region"] and ready[uid] <= sequence["opened_ns"],
                 "unbound recovery device")
        source = e.json(need(sequence, "raw"))
        coverage(str(sequence["epoch"]) == source["epoch"] and sequence["seq_id"] == source["sequence"],
                 "unbound device sequence")
        e.path(source["tags"])
        files = source["files"]
        for ref in files.values():
            e.path(ref)
        streams = {name.split("-")[0] for name in files}
        steps = {(step["step_id"], step["end_ns"]) for step in need(sequence, "steps")}
        coverage("seq" in streams and (not steps or {"ent", "step"} <= streams)
                 and (not sequence["tokens"] or "tok" in streams)
                 and all((t["step_id"], t["end_ns"]) in steps for t in sequence["tokens"]),
                 "missing sealed sequence, Step, entry or sample evidence")
        if sequence["tag"] in tags:
            identity = dict(tag=sequence["tag"], seq=int(sequence["seq_id"]), epoch=sequence["epoch"])
            native[uid, json.dumps(dict(op="open", **identity), sort_keys=True)] += 1
            sampled = {t["step_id"]: t["token"] for t in sequence["tokens"]}
            for step in sequence["steps"]:
                event = dict(op="step", **identity, step_id=step["step_id"], pos_last=step["pos_last"],
                             token=sampled.get(step["step_id"], 0))
                native[uid, json.dumps(event, sort_keys=True)] += 1
    coverage(not relayed - native, "missing native device operations")
    require(relayed == native, "recovery device work outside the result service")


def attempts(e, c, request, credential):
    """Every retry carries the same authenticated request, including the original bytes."""
    records = [e.http(c, identity) for identity in rows(request, "attempt_http_ids")]
    check_integrity(e, c, request, records[0])
    for record in records:
        coverage(record["method"] == "POST" and record["path"] == "/v1/chat/completions"
                 and record["region"] == request["region_sent"] in REGIONS
                 and e.request_header(record, "authorization") == "Bearer " + credential
                 and e.request_header(record, "x-idd-request-id") == request["id"]
                 and e.request_header(record, "idempotency-key") == request["idempotency_key"]
                 and request["idempotency_key"] and e.sent(c, record) == e.sent(c, records[0]),
                 "unbound crash request or changed retry")
    coverage(all(a["end_ns"] <= b["send_ns"] for a, b in zip(records, records[1:])), "overlapping retries")
    return records


def held_reply(e, c, account):
    [request] = [r for r in rows(c, "requests") if r["kind"] == "held-reply"]
    [hold] = rows(c, "held_replies")
    result, region = hold["result"], request["region_sent"]
    tag = "alpha/" + request["id"]
    body = request["body"]
    coverage(request["tenant"] == "alpha" and hold["id"] == request["id"] and result["tag"] == tag
             and body["model"] == "chat-small@1" and body["max_tokens"] == 1, "unbound held reply")
    records = attempts(e, c, request, account["key"])
    held_index = request["attempt_http_ids"].index(hold["held_http_id"])
    coverage(not any(e.ok(record) for record in records[:held_index]), "earlier success before the held reply")
    first, *retries = records[held_index:]
    answers = [r for r in retries if e.ok(r)]
    coverage(len(answers) == 2 and answers[-1] is retries[-1], "missing two successful replays")
    [kill] = [k for k in e.events(c, "platform-kill") if "released_ns" in k["detail"]]
    detail = kill["detail"]
    roles = {r["role"]: r["name"] for r in rows(c, "roles")}
    coverage(kill["region"] == region and detail["container"] == roles[region + "-platform"]
             and hold["device"] == roles[region + "-device"] and detail["signal"] == "KILL"
             and detail["kill_exit"] == 0 and detail["exit_code"] == 137 and detail["timed_out"] is False
             and first["send_ns"] <= result["held_ns"] <= kill["at_ns"] < first["end_ns"]
             and kill["at_ns"] < detail["ended_ns"] <= detail["released_ns"] <= detail["started_ns"]
             <= retries[0]["send_ns"], "no confirmed SIGKILL while the device reply was held")
    coverage(first["transport"] in ("lost", "timeout") and first["status"] is None
             and first["first_byte_ns"] is None and first["response_body"] is None,
             "the original exchange was not interrupted before any reply")

    work = sequences_by_tag(c).get(tag, [])
    samples = [(sequence, token) for sequence in work for token in sequence["tokens"]]
    coverage(samples, "missing held device sample")
    require(len(samples) == 1, "additional device work for the held reply")
    [(sequence, sample)] = samples
    coverage(sequence["device"] == hold["device"] and sequence["region"] == region
             and sequence["epoch"] == result["epoch"] and sequence["seq_id"] == str(result["seq"])
             and first["send_ns"] <= sequence["opened_ns"] <= sample["end_ns"] <= result["held_ns"]
             and all(result[key] == sample[key] for key in ("step_id", "pos_last", "token")),
             "the held result does not match the sealed sample")
    require(all(seq["opened_ns"] <= sample["end_ns"] and all(step["end_ns"] <= sample["end_ns"]
                for step in seq["steps"]) for seq in work), "new sequence or Step after production of the held result")
    verify_outputs(e, c, [(request, record) for record in answers])
    reply = e.json_body(c, answers[0])
    require(reply["id"] == request["id"] and reply["model"] == body["model"]
            and reply["system_fingerprint"] == "sim-1b-v1" and e.json_body(c, answers[1]) == reply
            and all(e.header(record, "x-idd-served-region") == region for record in answers),
            "same-region replays did not return the original response")

    conflict = e.http(c, hold["conflict_http_id"])
    changed = {**body, "seed": body["seed"] ^ 1}
    attempts(e, c, {**request, "body": changed, "attempt_http_ids": [conflict["id"]]}, account["key"])
    coverage(conflict["send_ns"] >= answers[-1]["end_ns"], "missing post-replay input change")
    error = e.error(c, conflict) or {}
    require(conflict["transport"] is None and conflict["status"] == 409 and error.get("code") == "CONFLICT"
            and error.get("definite") is True and error.get("retryable") is False,
            "changed input under the completed key did not receive a definite conflict")
    item = ("sim-1b-v1", None, body)
    output = e.oracle([item])[json.dumps(item, sort_keys=True)]
    return output["prompt_tokens"], output["completion_tokens"], conflict["end_ns"]
