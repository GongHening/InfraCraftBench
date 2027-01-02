# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Drive one linked history through the online rebuild, the faults, the upgrade and the rollback."""
import time
import uuid

from common import need, require
from cluster import write_json
from isolation import disconnected
from predicates import context
from quality import frozen_devices
from view_checks import exact, verify


class ViewHistory:
    def __init__(self, grade, work):
        self.grade, self.w = grade, work
        self.probes, self.requests = {}, {}
        self.tokens = {}
        self.completed = 0

    def send(self, name, scope, question, *, condition=None, k=4, answer=False, stream=False,
             opening=False, tenant="gamma", token=None, error=None, repeat=None, session=None):
        route = "answer" if answer else "retrieve"
        body = {"question" if answer else "query": question, "k":k, "filter":condition or self.group}
        if answer:
            body.update(stream=stream, max_tokens=6, template="rag-v2", seed=str(self.w.seed))
        if opening:
            body["view"] = "new"
        elif token is not None:
            body["view"] = token
        elif scope in self.tokens:
            body["view"] = self.tokens[scope]
        key, rid = uuid.uuid4().hex, uuid.uuid4().hex
        if repeat:
            route, original, key, rid = self.requests[repeat]
            body = dict(original)
            if error == "IDEMPOTENCY_CONFLICT":
                body["view"] = self.tokens[scope]
        self.requests[name] = route, body, key, rid
        self.probes[name] = scope, error, repeat
        response = self.w.send("POST", "/v1/" + route, kind=route, tenant=tenant, body=body, key=key, rid=rid,
                               purpose="view:"+name, gateway=(len(self.probes)-1)%2,
                               headers={"X-Quarry-Session":session} if session else {})
        if opening and not error:
            require(response[0] == 200, name + ": view creation failed")
            token = response[1].get("x-quarry-view")
            require(token and token.isascii() and 32 <= len(token) <= 128, name + ": invalid token")
            self.tokens[scope] = token

    def reduce(self, stage):
        w = self.w
        plan = w.cluster.path / f"view-probes-{stage}.json"
        write_json(plan, dict(stage=stage, prefix=self.prefix,
                              probes=[[name,*spec] for name,spec in self.probes.items()]))
        case = w.case("views", view_plan=plan, device_log=frozen_devices(w,"views-"+str(stage)))
        try:
            details = verify(self.grade.runtime(case), case)
        except (TypeError, KeyError, AttributeError, ValueError, IndexError) as exc:
            raise AssertionError("malformed view response: " + str(exc)) from exc
        self.completed = stage
        return details

    def challenge(self):
        # Choose a new question only after removals. Membership is identical in
        # both calculations, so changing just the reported model cannot work.
        case = self.w.case("views-challenge")
        ctx = context(self.grade.runtime(case), case)
        versions = [v for v in ctx.world.tenant_versions("gamma")
                    if v.doc_id in self.survivors and v.removed is None]
        need(len(versions) == len(self.survivors), "incomplete view challenge cohort")
        for _ in range(96):
            query = "Compare " + uuid.uuid4().hex
            orders = [[r["chunk_id"] for r in exact(ctx.embedder, model, query, versions, 5)]
                      for model in ("hng-128-v1","hng-128-v2")]
            if orders[0] != orders[1]:
                return query
        need(False, "no discriminating v1/v2 question")

    def prepare(self):
        self.grade.trial("X2-VIEW-001", self.open_first)

    def open_first(self):
        w = self.w
        # Private, single-chunk fixtures sharing one otherwise unused prefix.
        seed = w.doc("gamma", 860000 + w.seed % 100)
        self.prefix = seed.doc_id[:7]
        self.group = {"doc_id_prefix":self.prefix}
        docs = []
        for index in range(860000,870000):
            d = w.doc("gamma", index)
            if d.doc_id.startswith(self.prefix):
                docs.append(d)
                if len(docs) == 19:
                    break
        need(len(docs) == 19, "insufficient seeded view documents")
        self.docs = docs
        for r in w.parallel(lambda doc:w.put(doc,"view:seed"), docs[:16]):
            w.ok(r,"seed view fixture",(201,))
        self.long = w.doc("gamma",760000+w.seed)
        w.ok(w.put(self.long,"view:seed"), "multichunk control",(201,))
        time.sleep(3.1)
        q = "Find " + uuid.uuid4().hex
        self.send("control-1","live1",q,k=2)
        self.send("pin-1","old",q,k=2,opening=True)
        self.send("pin-retry","old",q,repeat="pin-1")
        self.send("volatile","old",q,k=2,answer=True,stream=True)
        # Derive victims from the independent scorer, never from the returned list.
        case = w.case("views-origin")
        ctx = context(self.grade.runtime(case), case)
        rows = [v for v in ctx.world.tenant_versions("gamma") if v.doc_id.startswith(self.prefix)]
        require(len(rows) == 16, "incorrect number of acknowledged view documents")
        leaders = exact(ctx.embedder,"hng-128-v1",q,rows,2)
        by_id = {d.doc_id:d for d in docs[:16]}
        first, second = [by_id[r["doc_id"]] for r in leaders]
        self.survivors = set(by_id) - {first.doc_id, second.doc_id}
        self.send("stable","old",q,answer=True,stream=True,condition={"doc_id_prefix":min(self.survivors)})
        token = self.tokens["old"]
        self.send("foreign","old",q,answer=True,tenant="alpha",error="INVALID_VIEW")
        self.send("tampered","old",q,token=("B" if token[0]=="A" else "A")+token[1:],error="INVALID_VIEW")
        self.send("malformed","old",q,token="?",answer=True,error="INVALID_VIEW")
        # The partitioning function is private. Disconnecting one replica per
        # shard guarantees a stale copy of both victims without losing a shard.
        isolated = [f"shard-{s}-{(s+w.seed)%2}" for s in range(w.config["index"]["shards"])]
        with disconnected(w.cluster, isolated):
            drop = w.remove(first,"view:delete")
            w.ok(drop,"delete leader",(200,))
            require(drop[1].get("x-quarry-session"), "delete missing session")
            self.send("immediate","old",q,condition={"doc_id_prefix":first.doc_id},
                      session=drop[1]["x-quarry-session"])
            w.ok(w.put(w.doc("gamma",second.index,1),"view:overwrite"),"replace second",(200,))
            w.ok(w.put(w.doc("gamma",first.index,1),"view:recreate"),"reuse deleted name",(201,))
            w.ok(w.put(docs[16],"view:between"),"between views",(201,))
            time.sleep(2.1)
            self.send("backfill","old",q,k=5)
            self.send("revoked","old",q,repeat="volatile",error="REPLAY_EXPIRED")
            self.send("revoked-pin","old",q,repeat="pin-1",error="REPLAY_EXPIRED")
        time.sleep(1.1)
        self.send("healed","old",q,k=5,answer=True)
        self.send("current","live1",q,condition={"doc_id_prefix":first.doc_id})
        return self.reduce(1)

    def switched(self):
        require(self.completed == 1, "initial view contract failed")
        w = self.w
        q = self.challenge()
        self.send("control-2","live2",q,k=5)
        self.send("pin-2","new",q,k=5,opening=True,answer=True,stream=True)
        self.send("limit","new",q,opening=True,answer=True,error="VIEW_LIMIT")
        self.send("changed","new",q,repeat="stable",error="IDEMPOTENCY_CONFLICT")
        self.send("stable-replay","old",q,repeat="stable")
        self.send("stale-replay","old",q,repeat="volatile",error="REPLAY_EXPIRED")
        for d in self.docs[17:]:
            w.ok(w.put(d,"view:late"),"post-cut addition",(201,))
        time.sleep(3.1)
        self.compare("switched",q)
        self.reduce(2)

    def upgraded(self):
        # The probes after the rebuild can already have decided the check.
        if not self.grade.decided("X2-VIEW-002"):
            self.grade.trial("X2-VIEW-002", self.follow_up)

    def follow_up(self):
        need(self.completed == 2, "the views were not probed after the rebuild")
        purge = self.w.after_purge("view:seed", 2)
        q = self.challenge()
        self.compare("upgraded",q)
        self.send("replay-new","new",q,repeat="pin-2")
        self.send("replay-old","old",q,repeat="stable")
        self.send("removed","old",q,repeat="volatile",error="REPLAY_EXPIRED")
        self.send("still-full","old",q,opening=True,error="VIEW_LIMIT")
        self.w.admin("ledger","view-ledger")
        return dict(self.reduce(3), purge=purge)

    def compare(self, phase, q):
        for scope in ("old","new","live2"):
            name = phase+"-"+scope
            self.send(name,scope,q,k=5)
            self.send(name+"-wide",scope,q,k=24)
            self.send(name+"-labels",scope,q,k=7,condition={**self.group,"labels":{"tier":["silver","bronze"]}})
            self.send(name+"-long",scope,q,k=3,answer=True,stream=scope=="old",
                      condition={"collections":[self.long.collection],"doc_id_prefix":self.long.doc_id})
            self.send(name+"-answer",scope,q,k=4,answer=True,stream=scope!="old")
