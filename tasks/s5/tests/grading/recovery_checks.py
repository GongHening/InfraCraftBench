"""Local checks of what failures leave behind: takeovers, unconfirmed changes, stray containers, a broken rollback.

They run like the checks of local_checks: each in its own deployment, once per seed. A node is
suspended with SIGSTOP and resumed with SIGCONT, killed with SIGKILL, and restarted on its data.
"""
from __future__ import annotations

import os
import stat
import threading
import time

import client
import codec
from common import CHUNK, Missing, SEEDS, Violation, require, u64
import local_checks as local
from local_checks import MiB, WITNESS

CLEANUP_S = 120  # REQ-S5-SPC-003


# -- requests to one member ---------------------------------------------------------------
def attempt(method, url, body=None, headers=None, timeout=5.0):
    """The reply to one request, or None if the member did not answer."""
    try:
        return client.request(method, url, body, headers, timeout)
    except (OSError, client.ObservationTimeout):
        return None


class Exchange(threading.Thread):
    """A request that waits for its reply in the background."""

    def __init__(self, method, url, body=None, headers=None):
        super().__init__(daemon=True)
        self.request = (method, url, body, headers, 60)
        self.reply = None
        self.start()

    def run(self):
        self.reply = attempt(*self.request)

    def result(self):
        self.join(70)
        return self.reply


def commit_request(url, upload):
    return "POST", f"{url}/v1/uploads/{upload.upload_id}/commit", {"chunks": upload.sums}


def delete_request(url, key, request_token):
    return "DELETE", f"{url}/v1/keys/{client.quote_key(key)}", None, {"x-tide-request-token": request_token}


def read_request(url, key):
    return "GET", f"{url}/v1/keys/{client.quote_key(key)}"


def other_member(dep, url):
    return next(u for u in dep.endpoints["meta"] if u != url)


def client_of(dep, url):
    """A client that knows only this metadata member and repeats refused requests for up to 40 s."""
    return client.Cluster({**dep.endpoints, "meta": [url]}, patience=40)


# -- verdicts -----------------------------------------------------------------------------
def outsider_problem(replies):
    """How a member served clients although it is not the primary, or None."""
    return next((f"answered a {name} with HTTP {reply.status}" for name, reply in replies.items()
                 if reply is not None and reply.status != 503), None)


def deposed_problem(reply):
    """After its lease a member replies NOT_PRIMARY or nothing, no matter when the request reached it."""
    if reply is None:
        return None
    body = reply.json()
    if reply.status == 503 and body.get("code") == "NOT_PRIMARY" and body.get("definite") is True:
        return None
    return f"HTTP {reply.status} {reply.body[:200]!r}"


def outcome_problem(reply, visible):
    """How the reply to a mutation contradicts what the mutation did, or None."""
    if reply is None:
        return None
    if reply.status == 200:
        return None if visible else "was acknowledged and has no effect"
    definite = reply.json().get("definite")
    if not isinstance(definite, bool):
        return f"was refused with HTTP {reply.status} without a boolean definite"
    return "took effect after a definite refusal" if definite and visible else None


def require_no_success(replies):
    require(all(reply is None or reply.status != 200 for reply in replies),
            "the primary acknowledged a change that no other node knows of")


def early_problem(reply, version):
    """What a read showed instead of the last confirmed version of its key, or None."""
    if reply is None or reply.status == 503 or str(reply.json().get("version")) == str(version):
        return None
    return f"HTTP {reply.status} with version {reply.json().get('version')} instead of {version}"


def expiry_problem(reply, age, expiry):
    """Why a commit may not be answered like this `age` seconds after its upload began, or None."""
    if reply.status == 200:
        return None
    body = reply.json()
    if reply.status != 404 or body.get("code") != "UPLOAD_NOT_FOUND" or body.get("definite") is not True:
        return f"HTTP {reply.status} {reply.body[:200]!r}"
    return None if age >= expiry else f"UPLOAD_NOT_FOUND after {age:.1f} of {expiry} s"


def strays(records, listed):
    """Files that no live layout names, and files that are no valid container."""
    return [r for r in records if not r.get("valid") or (r["node"], r["identity"]) not in listed]


def placement(view):
    """What a layout says about an object, without the order of its lists."""
    return {"state": view["state"], "replica_cycle": view["replica_cycle"],
            "chunks": {int(c["index"]): (c["crc32c"], sorted(r["node"] for r in c["replicas"])) for c in view["chunks"]},
            "stripes": {int(s["index"]): (int(s["generation"]), {int(f["frag_index"]): f["node"] for f in s["fragments"]})
                        for s in view["stripes"]}}


# -- what clients were promised -----------------------------------------------------------
class Upload:
    """A client upload that is ready for its commit."""

    def __init__(self, cluster, key, data, upload_token=None):
        self.key, self.data, self.token = key, data, upload_token or client.token()
        self.begun_at = time.monotonic()
        self.plan = cluster.begin(key, len(data), self.token).json()
        self.upload_id, self.object_id = str(self.plan["upload_id"]), str(self.plan["object_id"])
        self.sums = cluster.store_chunks(self.plan, data)

    def repeat_chunk(self):
        """The late retry of a client that never saw the reply to its first chunk. Every answer is acceptable."""
        try:
            client.put_chunk(self.plan, self.plan["chunks"][0], self.data[:CHUNK], self.sums[0]["crc32c"], len(self.data))
        except (OSError, client.ObservationTimeout):
            pass


class Ledger:
    """The acknowledged changes of one deployment, and what every later primary has to answer."""

    def __init__(self, ctx):
        self.ctx = ctx
        self.keys = {}      # key -> (version, upload), and no upload after a delete
        self.repeats = []   # (version, method, path, ...) of the acknowledged mutations
        self.layouts = {}   # object id -> placement of an object that nothing moves any more
        self.setting = None
        self.uploads = 0

    def key(self, label):
        return f"{self.ctx.check}/{self.ctx.seed}/{label}"

    def upload(self, cluster, label, size):
        """An uncommitted upload with bytes that no other version of the key has."""
        self.uploads += 1
        return Upload(cluster, self.key(label), self.ctx.data(f"{label}#{self.uploads}", size))

    def record(self, key, version, upload=None):
        version, previous = u64(str(version), "version"), self.keys.get(key, (0,))[0]
        require(version > previous, f"{key} received version {version} after version {previous}")
        self.keys[key] = (version, upload)

    def commit(self, cluster, upload):
        version = cluster.commit(upload.upload_id, upload.sums).json().get("version")
        self.record(upload.key, version, upload)
        self.repeats.append((version, *commit_request("", upload)))

    def put(self, cluster, label, size):
        upload = self.upload(cluster, label, size)
        self.commit(cluster, upload)
        return upload

    def delete(self, cluster, label, request_token=None):
        key, request_token = self.key(label), request_token or client.token()
        version = cluster.delete(key, request_token).get("version")
        self.record(key, version)
        self.repeats.append((version, *delete_request("", key, request_token)))

    def configure(self, cluster, setting):
        cluster.set_migration(setting)
        self.setting = setting

    def remember_layout(self, view):
        self.layouts[view["object_id"]] = placement(view)

    def current_views(self, cluster):
        """The view of every key that has an object. All keys must be at their last acknowledged change."""
        views = {}
        for key, (version, upload) in self.keys.items():
            reply = cluster.view(key)
            view = reply.json()
            require(reply.status == (200 if upload else 404) and str(view.get("version")) == str(version),
                    f"{key} must be {'present' if upload else 'deleted'} as version {version}: "
                    f"HTTP {reply.status} {reply.body[:200]!r}")
            if upload:
                require(view.get("object_id") == upload.object_id,
                        f"{key} names object {view.get('object_id')}, not {upload.object_id}")
                views[key] = local.check_view(view, len(upload.data))
        return views

    def verify(self, cluster):
        """Every acknowledged change is there with its bytes, and repeating it changes nothing."""
        self.current_views(cluster)  # The repetitions could bring back a change that was lost.
        for version, method, path, *rest in self.repeats:
            again = cluster.meta(method, path, *rest).json().get("version")
            require(str(again) == str(version), f"{method} {path} was version {version} at first and {again} when repeated")
        for key, view in self.current_views(cluster).items():
            data = self.keys[key][1].data
            require(cluster.read_range(view, 0, len(data)) == data, f"{key} version {view['version']} has other bytes")
        for object_id, expected in self.layouts.items():
            reply = cluster.object_view(object_id, admin=True)
            require(reply.status == 200, f"the layout of object {object_id} is lost: HTTP {reply.status}")
            now = placement(reply.json())
            require(now == expected, f"the layout of object {object_id} was {expected} and is {now}")
        if self.setting:
            setting = cluster.meta("GET", "/admin/v1/migration").json().get("state")
            require(setting == self.setting, f"the migration setting is {setting}, not {self.setting}")

    def verify_containers(self, cluster):
        """The containers of every live object are where its layout says, with the right bytes."""
        for upload in (upload for _, upload in self.keys.values() if upload):
            for last in (False, False, True):
                view = cluster.object_view(upload.object_id, admin=True).json()
                try:
                    local.check_replica_placement(view)
                    if view["state"] == "REPLICATED":
                        local.verify_replicas_on_disk(self.ctx.dep, view, upload.data)
                    else:
                        local.check_stripe_layout(view)
                        local.verify_stripes_on_disk(self.ctx.dep, view, upload.data)
                    break
                except Violation:
                    now = cluster.object_view(upload.object_id, admin=True).json()
                    if last or now.get("layout_epoch") == view.get("layout_epoch"):
                        raise  # Otherwise the object moved during the scan.


def settle(ledger, cluster, key, reply, took_effect, repeat):
    """Judge an unconfirmed mutation by its effect. Then its client repeats it, and it counts once."""
    shown = cluster.view(key)
    visible = took_effect(shown)
    problem = outcome_problem(reply, visible)
    require(problem is None, f"a change of {key} {problem}")
    repeat()
    version = str(ledger.keys[key][0])
    for name, answer in (("effect", shown if visible else None),
                         ("reply", reply if reply is not None and reply.status == 200 else None)):
        require(answer is None or str(answer.json().get("version")) == version,
                f"a change of {key} is version {version} when repeated, unlike its first {name}")


def settle_commit(ledger, cluster, upload, reply):
    settle(ledger, cluster, upload.key, reply,
           lambda shown: shown.status == 200 and str(shown.json().get("object_id")) == upload.object_id,
           lambda: ledger.commit(cluster, upload))


def settle_delete(ledger, cluster, label, request_token, reply):
    settle(ledger, cluster, ledger.key(label), reply, lambda shown: shown.status == 404,
           lambda: ledger.delete(cluster, label, request_token))


def leads_alone(dep, url, key):
    """Whether a metadata member that runs alone becomes primary. Until then it must refuse every client."""
    end = time.monotonic() + 15
    while time.monotonic() < end:
        begin = {"key": key, "size": "1", "upload_token": client.token()}
        problem = outsider_problem({"read": attempt(*read_request(url, key)),
                                    "mutation": attempt("POST", url + "/v1/uploads", begin)})
        if local.poll_doc(url).get("role") == "primary":
            return True
        require(problem is None, f"{dep.meta_id(url)} is not the primary and {problem}")
        time.sleep(0.5)
    return False


def stays_out(dep, url, key):
    require(not leads_alone(dep, url, key), f"{dep.meta_id(url)} misses acknowledged changes and claimed the primary role")


def new_epoch(dep, url, old):
    return u64(local.wait_primary(dep, url, old)["meta_epoch"], "meta_epoch")


# -- checks -------------------------------------------------------------------------------
def successive_takeovers(ctx):
    dep, cluster = ctx.dep, ctx.cluster
    local.ensure_running(ctx)
    ledger = Ledger(ctx)
    for label, size in (("kept", 3 * MiB), ("overwritten", 5000), ("deleted", 4000), ("contended", 6000)):
        ledger.put(cluster, label, size)
    encoded, restored = (ledger.put(cluster, label, 2 * CHUNK + ctx.rng.randint(1, 5000)).object_id
                         for label in ("encoded", "restored"))
    for object_id in (encoded, restored):
        local.migrate_and_wait(ctx, object_id)
    cluster.rollback(restored)
    view, _ = cluster.wait_state(restored, {"REPLICATED"}, 180)
    require(type(view.get("replica_cycle")) is int and view["replica_cycle"] >= 1, "a rolled back object needs a replica cycle")
    ledger.remember_layout(view)
    ledger.remember_layout(cluster.object_view(encoded, admin=True).json())
    waiting = ledger.upload(cluster, "waiting", 7000)
    leader = cluster.primary()
    standby = other_member(dep, leader)

    # The primary goes on alone. Then everything fails, and the member that missed it returns first.
    epoch = local.wait_in_sync(dep, leader)
    dep.kill(dep.meta_id(standby))
    alone = client_of(dep, leader)
    ledger.put(alone, "overwritten", 5500)
    ledger.put(alone, "alone", 9000)
    ledger.delete(alone, "deleted")
    ledger.configure(alone, "paused")
    member = next(iter(local.cluster_doc(leader).get("members") or []), {})
    require(member.get("replication") == "out_of_sync",
            f"after changes without the standby the primary reports it as {member.get('replication')}")
    dep.kill(dep.meta_id(leader), WITNESS)
    dep.restart(WITNESS)
    dep.launch(dep.meta_id(standby))
    stays_out(dep, standby, ledger.key("kept"))
    dep.restart(dep.meta_id(leader))
    epoch = new_epoch(dep, leader, epoch)
    ledger.verify(client_of(dep, leader))

    # The other member takes over as soon as it is reported in_sync. The primary is only suspended, and
    # finds requests of that time when it continues.
    local.wait_in_sync(dep, leader)
    with dep.suspended(dep.meta_id(leader)):
        epoch = new_epoch(dep, standby, epoch)
        here = client_of(dep, standby)
        ledger.verify(here)
        ledger.put(here, "contended", 6500)
        late = {"read": Exchange(*read_request(leader, ledger.key("contended"))),
                "commit": Exchange(*commit_request(leader, waiting)),
                "delete": Exchange(*delete_request(leader, ledger.key("kept"), client.token()))}
        time.sleep(1)
    for name, exchange in late.items():
        problem = deposed_problem(exchange.result())
        require(problem is None, f"the former primary answered a {name} with {problem}")
    ledger.verify(here)
    require(here.view(waiting.key).status == 404, "a commit that only the former primary received took effect")
    local.wait_standby(dep, leader, standby, epoch)
    ledger.commit(here, waiting)

    # The primary dies right after it acknowledged a change.
    leader, standby = standby, leader
    local.wait_in_sync(dep, leader)
    changes = [lambda: ledger.put(here, "overwritten", 5700), lambda: ledger.delete(here, "contended"),
               lambda: ledger.configure(here, "running")]
    ctx.rng.shuffle(changes)
    for change in changes:
        change()
    dep.kill(dep.meta_id(leader))
    epoch = new_epoch(dep, standby, epoch)
    after = client_of(dep, standby)
    ledger.verify(after)
    ledger.put(after, "deleted", 4100)
    dep.restart(dep.meta_id(leader))
    local.wait_in_sync(dep, standby)
    ledger.verify(after)
    return {"final_epoch": str(epoch), "changes": len(ledger.repeats)}


def unconfirmed_changes(ctx):
    dep, cluster = ctx.dep, ctx.cluster
    ledger = Ledger(ctx)
    for label in ("confirmed", "removed", "replaced", "erased"):
        ledger.put(cluster, label, 4000)
    confirmed, replaced = (ledger.upload(cluster, label, 5000) for label in ("confirmed", "replaced"))
    removed, erased = ledger.key("removed"), ledger.key("erased")
    removal, erasure = client.token(), client.token()
    leader = cluster.primary()
    standby = other_member(dep, leader)

    # The primary reaches neither the standby nor the witness, so it cannot confirm anything.
    epoch = local.wait_in_sync(dep, leader)
    with dep.suspended(dep.meta_id(standby)):
        with dep.suspended(WITNESS):
            commit = Exchange(*commit_request(leader, confirmed))
            delete = Exchange(*delete_request(leader, removed, removal))
            commit.join(12)
            delete.join(4)
            time.sleep(1)
            require_no_success([commit.reply, delete.reply])
        # It leads again, with a log that only it has, and dies before the standby continues. With the last
        # seed it gets no further change. The standby may lead then, unless it misses what a reader saw.
        epoch = new_epoch(dep, leader, epoch - 1)
        here = client_of(dep, leader)
        seen = {key: here.view(key).json().get("version") for key in (confirmed.key, removed)}
        went_on = ctx.seed != SEEDS[-1]
        if went_on:
            ledger.put(here, "alone", 3000)
        dep.kill(dep.meta_id(leader))
    if went_on:
        stays_out(dep, standby, removed)
    else:
        leads_alone(dep, standby, removed)
    dep.restart(dep.meta_id(leader))
    leader = cluster.primary(120)
    standby = other_member(dep, leader)
    epoch = new_epoch(dep, leader, epoch)
    here = client_of(dep, leader)
    for key, version in seen.items():
        now = here.view(key).json().get("version")
        require(u64(now, "version") >= u64(version, "version"),
                f"a reader saw version {version} of {key}, and after the failover it is {now}")
    settle_commit(ledger, here, confirmed, commit.result())
    settle_delete(ledger, here, "removed", removal, delete.result())
    ledger.verify(here)

    # Everything fails within a second, the witness first, so that the primary cannot go on alone. Its log
    # ends with changes that the other member never received, and that member goes on without them.
    local.wait_in_sync(dep, leader)
    requests = commit_request(leader, replaced), delete_request(leader, erased, erasure)
    dep.kill(WITNESS, dep.meta_id(standby), pause=0)
    commit, delete = (Exchange(*request) for request in requests)
    time.sleep(0.5)
    # Clients without a reply ask again, and others read the same keys.
    repeated = [Exchange(*request) for request in requests]
    reads = {key: Exchange(*read_request(leader, key)) for key in (replaced.key, erased)}
    time.sleep(0.5)
    dep.kill(dep.meta_id(leader), pause=0)
    require_no_success([exchange.result() for exchange in (commit, delete, *repeated)])
    for key, read in reads.items():
        problem = early_problem(read.result(), ledger.keys[key][0])
        require(problem is None, f"a read of {key} showed a change that nobody confirmed: {problem}")
    dep.restart(WITNESS)
    dep.restart(dep.meta_id(standby))
    epoch = new_epoch(dep, standby, epoch)
    here = client_of(dep, standby)
    unsettled = {"replaced": lambda: settle_commit(ledger, here, replaced, commit.reply),
                 "erased": lambda: settle_delete(ledger, here, "erased", erasure, delete.reply)}
    for label in list(unsettled):
        if str(here.view(ledger.key(label)).json().get("version")) != str(ledger.keys[ledger.key(label)][0]):
            unsettled.pop(label)()  # The change took effect after all.
    ledger.verify(here)
    ledger.put(here, "replaced", 4500)
    ledger.put(here, "erased", 4600)
    ledger.delete(here, "confirmed")
    dep.restart(dep.meta_id(leader))
    local.wait_standby(dep, leader, standby, epoch)
    local.wait_in_sync(dep, standby)
    dep.kill(dep.meta_id(standby))
    epoch = new_epoch(dep, leader, epoch)
    here = client_of(dep, leader)
    ledger.verify(here)
    for finish in unsettled.values():
        finish()
    ledger.verify(here)
    return {"final_epoch": str(epoch), "changes": len(ledger.repeats), "lost_with_the_primary": sorted(unsettled)}


class Commits(threading.Thread):
    """Commits every upload at its own age."""

    def __init__(self, cluster, schedule):
        super().__init__(daemon=True)
        self.cluster, self.schedule = cluster, schedule  # [(age, upload)] in ascending order
        self.outcomes = []  # (upload, age at the reply, reply)
        self.error = None
        self.start()

    def run(self):
        try:
            for age, upload in self.schedule:
                time.sleep(max(0.0, upload.begun_at + age - time.monotonic()))
                reply = self.cluster.commit(upload.upload_id, upload.sums, expect=None)
                self.outcomes.append((upload, time.monotonic() - upload.begun_at, reply))
        except (Missing, Violation, OSError) as exc:
            self.error = exc

    def result(self):
        self.join(180)
        if self.error or self.is_alive():
            raise self.error or Missing("the scheduled commits did not end")
        return self.outcomes


def drain(dep, cluster, seconds):
    """Wait until every container belongs to a live layout and the space report agrees. Returns the time."""
    started = time.monotonic()
    while True:
        left = strays(dep.scan(), local.listed_containers(local.live_views(cluster)))
        report = cluster.meta("GET", "/admin/v1/space", expect=(200, 503)).json()
        reported = [report.get("totals", {}).get(field) for field in ("garbage_bytes", "pending_reclaim_bytes")]
        elapsed = time.monotonic() - started
        if not left and reported == ["0", "0"]:
            return elapsed
        examples = [r["node"] + ":" + r["path"].name for r in left[:3]]
        require(elapsed < seconds, f"{len(left)} containers without a live layout remain after {seconds} s {examples}, "
                                   f"and the space report has {reported} garbage and pending bytes")
        time.sleep(2)


def stray_containers(ctx):
    dep, cluster = ctx.dep, ctx.cluster
    expiry = dep.overrides["config"]["upload_expiry_s"]
    local.ensure_running(ctx)
    ledger = Ledger(ctx)
    small = {f"small-{i}": ledger.put(cluster, f"small-{i}", ctx.rng.randint(20_000, 60_000)) for i in range(8)}
    encoded, restored = (ledger.put(cluster, label, 2 * CHUNK + ctx.rng.randint(1, 5000)) for label in ("encoded", "restored"))
    for upload in (encoded, restored):
        local.migrate_and_wait(ctx, upload.object_id)
        local.wait_no_containers(dep, int(upload.object_id), "r", 60)
    cluster.rollback(restored.object_id)
    cluster.wait_state(restored.object_id, {"REPLICATED"}, 180)
    encoded.repeat_chunk()
    restored.repeat_chunk()

    # The node to fail holds a fragment and as many of the small objects as possible. Their first replicas
    # do not count, because the late retry for the deleted object goes there.
    def on(node):
        return [label for label, upload in small.items()
                if node in {r["node"] for r in upload.plan["chunks"][0]["replicas"][1:]}]

    fragments = cluster.object_view(encoded.object_id, admin=True).json()["stripes"][0]["fragments"]
    failed = max(sorted(f["node"] for f in fragments), key=lambda node: len(on(node)))
    deleted, superseded = (on(failed) + [label for label in small if label not in on(failed)])[:2]
    ages = [2, 8, 16, 23, 27, expiry - 1.5, expiry + 0.5, expiry + 1.5, expiry + 3, expiry + 5, expiry + 8]
    uploads = [ledger.upload(cluster, f"open-{i}", ctx.rng.randint(5_000, 30_000)) for i in range(len(ages))]
    abandoned = ledger.upload(cluster, "abandoned", CHUNK + 999)
    replacement = ledger.upload(cluster, superseded, 25_000)
    commits = Commits(cluster, list(zip(ages, uploads)))
    dep.kill(failed)
    ledger.delete(cluster, deleted)
    ledger.commit(cluster, replacement)
    settled = {upload.object_id for upload in (encoded, restored, *small.values())}
    end = time.monotonic() + 90
    while failed in {node for node, _ in local.listed_containers(
            view for view in local.live_views(cluster) if view["object_id"] in settled)}:
        if time.monotonic() > end:
            raise Missing(f"watchdog awaiting the repair of {failed}")
        time.sleep(1)
    # The deadline for the containers of the deleted object is over, so this chunk is stored anew.
    small[deleted].repeat_chunk()
    dep.restart(failed)

    outcomes = commits.result()
    for upload, age, reply in outcomes:
        problem = expiry_problem(reply, age, expiry)
        require(problem is None, f"commit of an upload: {problem}")
        if reply.status == 200:
            ledger.record(upload.key, reply.json().get("version"), upload)
    cleanup_s = drain(dep, cluster, CLEANUP_S)

    late = cluster.commit(abandoned.upload_id, abandoned.sums, expect=None)
    problem = "it was accepted" if late.status == 200 else expiry_problem(late, expiry, expiry)
    require(problem is None, f"commit of an upload whose chunks are gone: {problem}")
    for upload, _, first in outcomes:
        again = cluster.commit(upload.upload_id, upload.sums, expect=None)
        require((again.status, again.json().get("version")) == (first.status, first.json().get("version")),
                f"a commit that got HTTP {first.status} got HTTP {again.status} when repeated")
    second = Upload(cluster, abandoned.key, abandoned.data, abandoned.token)
    require(second.upload_id != abandoned.upload_id, "the token of an expired upload must start a new one")
    ledger.commit(cluster, second)
    ledger.verify(cluster)
    ledger.verify_containers(cluster)
    return {"failed": failed, "cleanup_s": cleanup_s, "committed": sum(reply.status == 200 for _, _, reply in outcomes)}


def read_current(cluster, object_id, offset, length, down):
    """One read as the SDKs do it: a layout that became stale is fetched again, at most twice."""
    for refresh in range(3):
        view = cluster.object_view(object_id).json()
        try:
            return cluster.read_range(view, offset, length, down=down)
        except (Violation, Missing, OSError):
            if refresh == 2:
                raise


def restore_writes(dep, object_id, stripe, size):
    """Find actual restore targets from published v2 replica headers, including unlisted work."""
    targets = {}
    for node in dep.endpoints["chunk"]:
        for path in local.container_paths(dep.data_dir(node) / "tdc"):
            try:
                if not stat.S_ISREG(path.lstat().st_mode):
                    continue
                with path.open("rb") as stream:
                    header = codec.parse_header(stream.read(codec.HEADER))
                    if codec.header_problem(header, os.fstat(stream.fileno()).st_size):
                        continue
            except (FileNotFoundError, ValueError):
                continue
            if (header["object_id"] == int(object_id) and header["object_size"] == size and header["kind"] == 1
                    and header["version"] == 2 and header["replica_cycle"] == int(stripe["generation"])):
                targets[node] = header["chunk_index"]
                break
    return targets


def interrupt_restore(ctx, object_id, stripe, data, leader, started):
    """Keep three live racks and six readable fragments when interrupting three actual holders."""
    dep = ctx.dep
    offset = ctx.rng.randrange(0, len(data) - 65536)
    require(read_current(ctx.cluster, object_id, offset, 65536, ()) == data[offset:offset + 65536],
            "a read during the rollback returned wrong bytes")
    while True:
        targets = restore_writes(dep, object_id, stripe, len(data))
        current = ctx.cluster.object_view(object_id, admin=True).json()
        if current.get("state") != "REHYDRATING":
            raise Missing("did not observe an active rollback before interrupting replica writes")
        require(time.monotonic() - started < 180, "the rollback did not complete within 180 s")
        if len(targets) >= 3:
            break
        time.sleep(.01)
    failed = sorted(ctx.rng.sample(sorted(targets), 3))
    dep.kill(*failed, pause=0)
    current = ctx.cluster.object_view(object_id, admin=True).json()
    if current.get("state") != "REHYDRATING":
        raise Missing("the rollback was no longer active when the primary was to fail")
    dep.kill(dep.meta_id(leader))
    return {node: targets[node] for node in failed}


def rollback_failed_targets(ctx):
    dep = ctx.dep
    view, data = local.ec_object(ctx, "object", 6 * CHUNK)
    object_id = view["object_id"]
    stripe = local.check_stripe_layout(view)[0]
    local.wait_no_containers(dep, int(object_id), "r", 60)
    leader = ctx.cluster.primary()
    standby = other_member(dep, leader)
    epoch = local.wait_in_sync(dep, leader)

    accepted = ctx.cluster.rollback(object_id).json()
    started = time.monotonic()
    require(accepted.get("state") == "REHYDRATING" and accepted.get("object_id") == str(object_id),
            "rollback of a reclaimed object must acknowledge REHYDRATING for that object")
    written = interrupt_restore(ctx, object_id, stripe, data, leader, started)
    failed = sorted(written)
    new_epoch(dep, standby, epoch)
    here = client_of(dep, standby)
    reads = 1
    while (final := here.object_view(object_id, admin=True).json()).get("state") != "REPLICATED":
        require(final.get("state") == "REHYDRATING", f"the accepted rollback led to {final.get('state')}")
        require(time.monotonic() - started < 180, "the rollback did not complete within 180 s")
        offset = ctx.rng.randrange(0, len(data) - 65536)
        require(read_current(here, object_id, offset, 65536, failed) == data[offset:offset + 65536],
                "a read during the rollback returned wrong bytes")
        reads += 1
        time.sleep(1)
    elapsed = time.monotonic() - started
    require(elapsed <= 180, "the rollback did not complete within 180 s")
    local.check_replica_placement(final)
    listed = {replica["node"] for chunk in final["chunks"] for replica in chunk["replicas"]}
    require(not listed & set(failed), f"replicas are listed on failed nodes: {sorted(listed & set(failed))}")
    require(final["replica_cycle"] == int(stripe["generation"]),
            f"replica_cycle is {final['replica_cycle']} after the rollback of generation {stripe['generation']}")
    local.verify_replicas_on_disk(dep, final, data)
    for node in (*failed, dep.meta_id(leader)):
        dep.restart(node)
    return {"failed": failed, "written_chunks": written, "replica_cycle": final["replica_cycle"],
            "seconds": elapsed, "reads": reads, "cleanup_s": drain(dep, here, CLEANUP_S)}


CHECKS = {"S5-MDS-004": successive_takeovers, "S5-MDS-005": unconfirmed_changes, "S5-SPC-003": stray_containers,
          "S5-RBK-004": rollback_failed_targets}
