# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Open views while documents change, and read them again until the end of the run (REQ-X2-VIEW-004)."""
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor
import re
import threading
import time
import uuid

from common import NS, need, require
from predicates import context
from view_checks import check_rows, exact
from world import workload


TENANTS = ("alpha", "beta", "scale")
# What happens to the documents of a tenant while its two views are opened, and to how many of them.
FATES = (("keep", 8), ("overwrite", 14), ("delete", 8), ("create", 14))
# The number of writes that are acknowledged before each view is opened.
OPENINGS = (8, 22)
STAGES = ("after the race", "after the purge")

# One write: the versions of its document before and after it (None: absent), and when it was sent and acknowledged.
Change = namedtuple("Change", "kind doc_id old new sent acknowledged")


def cut(shown, opened, ended, kept, changes, label):
    """The changes that a view contains, by the versions {document: [version]} in the response that opened it.

    A cut is one instant of the opening. So it contains every write acknowledged before the opening was sent, none that
    was sent after the response, and with a write also every write that was acknowledged before that one was sent. A
    version that was removed after the cut can be missing already."""
    require(shown.keys() <= kept.keys() | {change.doc_id for change in changes}, f"{label}: unknown documents")
    for doc_id, version in kept.items():
        require(shown.get(doc_id) == [version], f"{label}: {shown.get(doc_id)} instead of the only version of {doc_id}")
    included, excluded = [], []
    for change in changes:
        found = shown.get(change.doc_id, [])
        if found and found == [change.new]:
            require(change.sent < ended, f"{label}: contains a version that was written after its opening")
            included.append(change)
        elif found:
            require(found == [change.old], f"{label}: {change.doc_id} has versions {found}")
            excluded.append(change)
        else:
            require(change.old is None or change.sent < ended, f"{label}: the live version of {change.doc_id} is missing")
            if change.new:
                excluded.append(change)
            # The deletion of a document that is not shown can be on either side of the cut.
    limit = max([opened] + [change.sent for change in included])
    missing = [f"{change.kind} of {change.doc_id}" for change in excluded if change.acknowledged < limit]
    require(not missing, f"{label}: lacks {missing[:3]}, which had been acknowledged before "
                         f"{'the opening' if limit == opened else 'a write that it contains'} was sent")
    return included


class Race:
    """The writes of four clients to one tenant and the views opened among them."""

    def __init__(self, work, tenant):
        self.work, self.tenant = work, tenant
        self.documents = self.group()
        self.condition = {"doc_id_prefix":self.documents["keep"][0].doc_id[:7]}
        self.versions, self.changes, self.views = {}, [], []

    def group(self):
        """Documents of one sentence that share a prefix which nothing else in the run has."""
        def topic(index):
            return workload.Rng(workload.key(workload.VERSION,self.work.seed,self.tenant,index)).below(workload.TOPICS)
        chosen = topic(870000 + self.work.seed%100)
        documents = (self.work.doc(self.tenant,index) for index in range(870000,880000) if topic(index) == chosen)
        return {fate:[next(documents) for _ in range(count)] for fate,count in FATES}

    def seed(self):
        docs = [doc for fate,docs in self.documents.items() if fate != "create" for doc in docs]
        for doc, reply in zip(docs,self.work.parallel(lambda doc:self.work.put(doc,"view-race:seed"),docs)):
            self.versions[doc.doc_id] = self.work.ok(reply,"view document",(201,))["version"]

    def write(self, kind, doc):
        work, old = self.work, self.versions.get(doc.doc_id)
        if kind == "overwrite":
            doc = work.doc(self.tenant,doc.index,1)
        sent = time.monotonic_ns()
        reply = (work.remove if kind == "delete" else work.put)(doc,"view-race:write")
        acknowledged = time.monotonic_ns()
        body = work.ok(reply,f"{kind} while a view is opened")
        return Change(kind,doc.doc_id,old,body.get("version"),sent,acknowledged)

    def run(self):
        steps = [(kind,doc) for kind,docs in self.documents.items() if kind != "keep" for doc in docs]
        steps.sort(key=lambda step:workload.key(self.work.seed,step[1].doc_id))
        progress = threading.Condition()

        def client(own):
            for step in own:
                change = self.write(*step)
                with progress:
                    self.changes.append(change)
                    progress.notify_all()
                time.sleep(.01)

        with ThreadPoolExecutor(max_workers=4) as pool:
            clients = [pool.submit(client,steps[number::4]) for number in range(4)]
            for count in OPENINGS:
                with progress:
                    progress.wait_for(lambda:len(self.changes) >= count,timeout=10)
                self.views.append(self.query("new",len(self.views)) + ([],))
            for running in clients:
                running.result()

    def query(self, view, gateway):
        """Read all documents of the group. Returns the times of sending and of the response, the query and the reply."""
        text, sent = "Find " + uuid.uuid4().hex, time.monotonic_ns()
        reply = self.work.send("POST","/v1/retrieve",tenant=self.tenant,kind="retrieve",
                               purpose="view-race:open" if view == "new" else "view-race:read",gateway=gateway,
                               body={"query":text, "k":50, "filter":self.condition, "view":view})
        return sent, time.monotonic_ns(), text, reply

    def read(self, stage):
        for number,(opened, _, _, opening, reads) in enumerate(self.views):
            token = self.work.body(opening).get("view")
            require(isinstance(token, str) and re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token)
                    and opening[1].get("x-quarry-view") == token, f"{self.tenant}: invalid opening token")
            need(time.monotonic_ns() < opened + 2700*NS, "view follow-up outside its lifetime")
            reads.append((stage,*self.query(token,(number + len(reads) + 1)%2)))

    def judge(self, ctx, stages):
        """Returns how many openings met a write in progress, and the number of reads."""
        work, model = self.work, self.work.config["embedding"]["model"]
        kept = {doc.doc_id:self.versions[doc.doc_id] for doc in self.documents["keep"]}
        versions = {(v.doc_id,str(v.version)):v for v in ctx.world.tenant_versions(self.tenant)}
        met = count = 0
        before, tokens = set(), set()
        need(len(self.views) == len(OPENINGS), f"{self.tenant}: missing view opening")
        # No switch has occurred yet. Use the generation previously observed on this tenant's live traffic.
        generation = next((x.header("x-quarry-index-generation") for x in reversed(ctx.case.exchanges)
                           if x.tenant == self.tenant and x.route == "retrieve" and x.ok and x.complete
                           and x.end < self.views[0][0] and x.header("x-quarry-view") is None), None)
        need(generation, f"{self.tenant}: missing live generation control")

        def check(query, reply, members, label):
            body = work.ok(reply,label,(200,))
            headers = reply[1]
            require(body["partial"] is False and body["missing_shards"] == []
                    and body["embedding_model"] == headers.get("x-quarry-embedding-model") == model
                    and body["view"] == headers.get("x-quarry-view") == token
                    and body["index_generation"] == headers.get("x-quarry-index-generation") == generation
                    and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", generation),
                    f"{label}: wrong view, model or generation, or partial")
            check_rows(body["results"],exact(ctx.embedder,model,query,[versions[item] for item in members],50),label)

        for number,(opened,ended,query,opening,reads) in enumerate(self.views,1):
            label = f"view {number} of {self.tenant}"
            body = work.ok(opening,f"opening of {label}",(200,))
            token, shown = body.get("view"), {}
            require(isinstance(token, str) and re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token)
                    and token not in tokens, f"{label}: missing or reused view token")
            tokens.add(token)
            need(tuple(r[0] for r in reads) == stages, f"{label}: incomplete follow-up schedule")
            for row in body["results"]:
                shown.setdefault(row["doc_id"],[]).append(row["doc_version"])
            included = cut(shown,opened,ended,kept,self.changes,label)
            require(before <= {change.doc_id for change in included},f"{label}: lacks a write that the earlier view contains")
            before = {change.doc_id for change in included}
            check(query,opening,[(doc_id,version) for doc_id,(version,) in shown.items()],f"opening of {label}")
            members = [*kept.items(), *((change.doc_id,change.new) for change in included)]
            for stage,sent,_,text,reply in reads:
                need(ended <= sent < opened + 2700*NS, f"{label}: read outside view lifetime")
                check(text,reply,members,f"{label} {stage}")
            met += any(change.sent < ended and change.acknowledged > opened for change in self.changes)
            count += len(reads)
        return met, count


class ViewRace:
    def __init__(self, grade, work):
        self.grade, self.work, self.races = grade, work, []

    def run(self):
        """Raises when an opening or a read right after the race is wrong. The later reads decide otherwise."""
        races = [Race(self.work,tenant) for tenant in TENANTS]
        for race in races:
            race.seed()
        self.work.parallel(Race.run,races)
        # From here on every removed version must have disappeared.
        time.sleep(2.1)
        for race in races:
            race.read(STAGES[0])
        self.races = races
        self.judge(STAGES[:1])

    def finish(self):
        if not self.grade.decided("X2-VIEW-003"):
            self.grade.trial("X2-VIEW-003",self.read_late)

    def read_late(self):
        need(self.races, "no view was opened during writes")
        removed = sum(n for fate, n in FATES if fate in ("delete", "overwrite"))
        purge = self.work.after_purge("view-race:seed", len(TENANTS) * removed)
        for race in self.races:
            race.read(STAGES[1])
        return dict(self.judge(STAGES), purge=purge)

    def judge(self, stages):
        need(tuple(race.tenant for race in self.races) == TENANTS, "missing view-race tenant")
        case = self.work.case("view-race")
        ctx = context(self.grade.runtime(case),case)
        try:
            results = [race.judge(ctx, stages) for race in self.races]
        except (TypeError, KeyError, AttributeError, ValueError, IndexError) as error:
            raise AssertionError(f"malformed view response: {error}") from error
        met, reads = map(sum,zip(*results))
        need(met >= 3, f"only {met} views were opened during a write")
        return {"views":sum(len(race.views) for race in self.races), "writes":sum(len(race.changes) for race in self.races),
                "openings_during_writes":met, "reads":reads}
