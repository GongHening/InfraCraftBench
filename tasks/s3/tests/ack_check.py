# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Judge lost manifest receipts and the end of write authority from independent evidence."""
from collections import defaultdict


ROLES = {"optim.safetensors": "optimizer", "model.safetensors": "model",
         "extra.json": "extra", "padding.bin": "padding"}


def require(condition, diagnostic):
    if not condition:
        raise ValueError(diagnostic)


def one(rows, diagnostic):
    values = list(rows)
    require(len(values) == 1, f"{diagnostic}: expected one, found {len(values)}")
    return values[0]


def check_epochs(blob, job, attempts):
    """Validate admission and effective mutations against the raw grant order."""
    grants = {}
    for event in blob:
        op = event["op"]
        if op == "epoch_grant":
            require(event["job"] == job and event["epoch"] == len(grants)+1 and
                    event["attempt"] not in grants, "invalid or repeated write epoch")
            grants[event["attempt"]] = event
        if op in {"put_start", "delete"} or (op == "put_complete" and event["status"] == 201):
            require(grants and event["epoch"] == len(grants) and event["key"].startswith(job + "/"),
                    f"{op} outside active job epoch")
    # Later epochs end the job.
    require(list(grants)[:len(attempts)] == attempts, "epochs do not correspond to the observed cohorts")
    return grants


def check_transfer(blob, cut, key, installed, before):
    """Correlate the original upload, including a late completion after socket death."""
    related = [event for event in blob if event.get("transfer") == cut["transfer"]]
    start = one((r for r in related if r["op"] == "put_start"), "old PUT start")
    end = one((r for r in related if r["op"] == "put_complete"), "old PUT decision")
    closed = one((r for r in related if r["op"] == "upload_closed"), "old PUT close")
    written = [r for r in related if r["op"] == "upload_write"]
    require(written and start["key"] == end["key"] == key and
            start["epoch"] == end["epoch"] == cut["epoch"] and
            0 < start["size"] == written[-1]["bytes"] == end["bytes"] and
            end["sha256"] == cut["received_sha256"] == cut["local_sha256"] and
            start["at_ns"] <= written[-1]["at_ns"] <= cut["at_ns"] < closed["at_ns"],
            "old manifest upload was incomplete or changed")
    releases = [r for r in blob if r["op"] == "manifest_release"]
    if before:
        release = one(releases, "delayed PUT release")
        require(end["status"] == 409 and "version" not in end and
                release["transfer"] == cut["transfer"] and release["replacement"] == installed["attempt"] and
                installed["local_manifest_sha256"] != cut["received_sha256"] and
                cut["at_ns"] < installed["at_ns"] <= release["at_ns"] <= end["at_ns"] <= closed["at_ns"],
                "old PUT was not rejected after durable replacement")
    else:
        require(not releases and end["status"] == 201 and end.get("version") and
                end["sha256"] == installed["local_manifest_sha256"] and
                end["at_ns"] <= installed["at_ns"] <= cut["at_ns"],
                "lost success receipt did not follow durable storage")
    return closed["at_ns"]


def check_manifest(manifest, job, step, attempt, pad_bytes):
    """Identity, shard roles and padding ranges, as fixed by checkpoint.schema.json."""
    require((manifest["job_id"], manifest["attempt_id"], manifest["step"], manifest["world_size"],
             manifest["format"], manifest["pad_bytes"]) == (job, attempt, step, 4, "s3-sharded-v1", pad_bytes),
            "manifest identity does not match captured job, step, or author")
    for item in manifest["files"]:
        rank, name = item["path"].split("/")
        require((f"rank-{item['rank']}", item["role"]) == (rank, ROLES[name]), "wrong shard rank or role")
        if name == "padding.bin":
            require(item["pad_offset"] == item["rank"] * (pad_bytes // 4), "wrong padding range")


def check_generation(record, entry, epoch, through_ns, *, pending=False):
    """Recompute the full immutable image and match its exact object history."""
    job, step, owner = entry["job"], entry["step"], entry["attempt"]
    check_manifest(entry["manifest"], job, step, owner, record.job["state_pad_mb"] << 20)
    require(entry["local_manifest_sha256"] == entry["remote_manifest_sha256"] and
            len(entry["files"]) == 16 and not record.snapshot([entry]), "wrong checkpoint state")
    prefix = f"{job}/{step}/"
    files = {f["path"]: f for f in entry["files"]}
    require(set(files) == {f"rank-{rank}/{name}" for rank in range(4) for name in ROLES},
            "incomplete checkpoint file set")
    fsyncs = {(r["attempt"], r["step"], r["rank"], r["role"], r["inode"])
              for r in record.observed["shard_fsyncs"]}
    objects = {}
    for rel, file in files.items():
        rank, name = rel.split("/")
        require(file["rank"] == int(rank[-1]) and file["role"] == ROLES[name] and
                file["manifest_sha256"] == file["local_sha256"] == file["remote_sha256"] and
                file["manifest_bytes"] == file["local_bytes"] == file["remote_bytes"] and
                (owner, step, file["rank"], name, file["local_inode"]) in fsyncs,
                f"{prefix}{rel}: missing original durable shard")
        objects[rel] = file["manifest_sha256"]
    if not pending:
        objects["manifest.json"] = entry["local_manifest_sha256"]
    history = [r for r in record.blob if r["op"] in {"put_complete", "delete"}
               and r.get("status", 201) == 201 and r["at_ns"] <= through_ns and r["key"].startswith(prefix)]
    versions = {}
    for rel, digest in objects.items():
        last = [r for r in history if r["key"] == prefix + rel]
        require(last and last[-1]["op"] == "put_complete" and last[-1]["epoch"] == epoch and
                last[-1]["sha256"] == digest and (pending or last[-1]["at_ns"] <= entry["at_ns"]),
                f"{prefix}{rel}: wrong writer or post-commit mutation")
        versions[rel] = last[-1]["version"]
    if pending:
        require(not any(r["key"] == prefix + "manifest.json" for r in history),
                "manifest visible before old PUT was released")
    return versions


def ack_failures(record):
    fault, = record.case["faults"]
    before = record.case["kind"] == "ack_before"
    step = fault["trigger_step"]
    interval = record.job["checkpoint"]["interval_steps"]
    previous = step - interval
    require(step == 2*interval-1 and previous >= 0, "fault must straddle the second checkpoint")
    starts = defaultdict(list)
    for row in record.audit:
        if row["record"]["event"] == "process_start":
            starts[row["record"]["attempt_id"]].append(row)
    attempts = sorted(starts, key=lambda a: min(r["at_ns"] for r in starts[a]))
    expected = [None, previous, step] if before else [None, step]
    require(len(attempts) == len(expected), "missing or unexpected recovery cohort")
    original, final = attempts[0], attempts[-1]
    author = attempts[1] if before else original
    job = record.observed["terminal"]["id"]
    grants = check_epochs(record.blob, job, attempts)
    host = record.host
    require(not any(r["op"] in {"ack_cancelled", "ack_window_error"} for r in host),
            "old upload cancelled or failed before its decision")
    cut = one((r for r in host if r["op"] == "ack_cut"), "manifest crash cut")
    require((cut["attempt"], cut["step"], cut["phase"], cut["epoch"]) ==
            (original, step, fault["phase"], grants[original]["epoch"]), "wrong crash window")
    due = list(range(interval-1, record.last, interval)) + [record.last]
    require(sorted(e["step"] for e in record.commits) == due, "missing or duplicate durable generation")
    commits = {e["step"]: e for e in record.commits}
    for c, image in commits.items():
        writer = original if c < step else author if c == step else final
        require(image["attempt"] == writer and image["job"] == job, "wrong generation owner")
    installed = commits[step]
    key = f"{job}/{step}/manifest.json"
    closed = check_transfer(record.blob, cut, key, installed, before)
    changed = one((r for r in record.blob if r["op"] == "put_complete" and
                   r["key"] == key and r["status"] == 201), "installed manifest version")
    require(changed["epoch"] == grants[author]["epoch"], "wrong manifest write epoch")
    provisional = [r for r in host if r["op"] == "pending_files"]
    if before:
        staged = one(provisional, "uninstalled generation")
        require((staged["job"], staged["step"], staged["attempt"], staged["local_manifest_sha256"]) ==
                (job, step, original, cut["received_sha256"]), "wrong tentative generation")
        check_generation(record, staged, cut["epoch"], cut["at_ns"], pending=True)
    else:
        require(not provisional, "installed generation treated as provisional")

    for index, (attempt, resume) in enumerate(zip(attempts, expected)):
        group = starts[attempt]
        require(sorted(r["record"]["rank"] for r in group) == list(range(4)) and
                all(r["record"]["resumed_from_step"] == resume and r["record"]["job_id"] == job and
                    r["at_ns"] > grants[attempt]["at_ns"] for r in group),
                "wrong resume generation, membership, or epoch")
        first = 0 if resume is None else resume + 1
        stop = record.last if attempt == final else step
        require(sorted(s for a, s in record.complete if a == attempt) == list(range(first, stop+1)),
                "wrong recomputation interval or incomplete recovered trajectory")
        if resume is not None:
            reads = [r for r in host if r["op"] == "ack_read" and r["attempt"] == attempt]
            require(len(reads) == 4, "missing pinned reads")
            catalog = one((r for r in host if r["op"] == "ack_catalog" and r["attempt"] == attempt),
                          "live recovery catalog")
            require(catalog["status"] == 200 and catalog["reply"] ==
                    {"job_id": job, "steps": [s for s in due if s <= resume]}, "premature or lost catalog entry")
            image = commits[resume]
            require(catalog["files"] == {
                f["path"]: [f["local_inode"], f["local_sha256"], f["remote_sha256"]] for f in image["files"]
            }, "the pinned data changed between publication and restore")
            through = max([catalog["at_ns"]] + [r["at_ns"] for r in reads])
            versions = check_generation(record, image, grants[image["attempt"]]["epoch"], through)
            for rank in group:
                read = one((r for r in reads if r["rank"] == rank["record"]["rank"] and
                            r["pid"] == rank["pid"]), "rank's actual source")
                require(read["step"] == resume and read["owner"] == image["attempt"] and
                        read["version"] == versions["manifest.json"] and read["inode"] == image["manifest_inode"] and
                        read["local_sha256"] == read["remote_sha256"] == image["local_manifest_sha256"] and
                        grants[attempt]["at_ns"] < read["at_ns"] < rank["at_ns"],
                        "recovery changed or used the wrong manifest")
        if attempt == final:
            continue
        pid = next(r["pid"] for r in group if r["record"]["rank"] == 0)
        for rank, target in ([(0, pid), (None, cut["io_pid"])] if index == 0 else [(0, pid)]):
            events = [r for r in host if r["op"] in {"signal", "pidfd_exit"} and
                      (r["attempt"], r["rank"], r["pid"]) == (attempt, rank, target)]
            lower = cut["at_ns"] if index == 0 else closed
            require([r["op"] for r in events] == ["signal", "pidfd_exit"] and
                    events[0]["signal"] == 9 and events[1]["observed"] and
                    lower < events[0]["at_ns"] <= events[1]["at_ns"] < grants[attempts[index+1]]["at_ns"],
                    "missing proven process death at the publication boundary")
    return []


def fence_failures(record):
    """A cancelled or failed job is only reported as ended once a new epoch has fenced its last cohort."""
    require(record.observed["terminal"]["state"] == record.case["expected_terminal"],
            "the job did not reach its terminal state")
    grants = {row["attempt"]: row for row in record.blob if row["op"] == "epoch_grant"}
    attempts = list(record.attempts())
    require(attempts and set(attempts) <= set(grants), "a cohort ran without a write epoch")
    last = max(grants[attempt]["epoch"] for attempt in attempts)
    require(any(row["epoch"] > last and row["at_ns"] <= record.end for row in grants.values()),
            "the terminal state was reported before a new write epoch")
    if record.case["kind"] != "ack_cancel":
        return []
    require(not any(r["op"] in {"ack_cancelled", "ack_window_error"} for r in record.host),
            "held upload cancelled or failed before its decision")
    cut = one((r for r in record.host if r["op"] == "ack_cut"), "manifest crash cut")
    related = [event for event in record.blob if event.get("transfer") == cut["transfer"]]
    start = one((r for r in related if r["op"] == "put_start"), "held PUT start")
    release = one((r for r in related if r["op"] == "manifest_release"), "held PUT release")
    end = one((r for r in related if r["op"] == "put_complete"), "held PUT decision")
    require(start["epoch"] == cut["epoch"] == grants[cut["attempt"]]["epoch"] == last,
            "the held upload does not belong to the last cohort")
    require(cut["at_ns"] < record.end <= release["at_ns"] <= end["at_ns"], "the held upload was released early")
    require(end["status"] == 409 and "version" not in end and end["sha256"] == cut["received_sha256"],
            "an upload of the cancelled job took effect after its terminal state")
    return []
