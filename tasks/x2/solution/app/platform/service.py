"""Quarry gateway, commit coordinator, index applier, shard and generation HTTP processes."""
from collections import Counter, defaultdict
from contextlib import contextmanager, nullcontext
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import hashlib
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import itertools
import json
import os
from pathlib import Path
import re
import secrets
import sys
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit
import uuid

import hng
from index import Shard
from observability import BUCKETS, Telemetry, context, exposition, histogram, linked, sample
from quarry import call, check_body, compact, describe, Error, internal, now_ms, required, session_token, session_version, shard_for
from storage import Bucket, doc_key, Writer

TRANSPORT = (OSError, HTTPException, ValueError)

UNITS = ("ingest_bytes","embed_chunks","embed_queries","retrieve_requests","answer_requests","prompt_tokens","completion_tokens")


class Coordinator:
    def __init__(self, app):
        self.app, self.settings, self.bucket = app, app.settings, app.bucket
        self.writer = Writer(self.settings,self.bucket,app.telemetry)
        self.pool = ThreadPoolExecutor(max_workers=128)
        self.receipt_lock = threading.Lock()
        self.locks = {}
        self.indexes = itertools.count()
        self.generator_indexes = itertools.count()
        self.generation_lock = threading.Lock()
        self.operations = {}
        self.views = defaultdict(dict)
        self.view_locks = {tenant: threading.Lock() for tenant in self.settings["config"]["tenants"]}
        self.alert_times = {}
        self.receipts = {}
        self.pending_receipts = {}
        self.pending_lock = threading.Lock()
        self.quota_lock = threading.Lock()
        self.rates = {}
        self.inflight = defaultdict(int)
        self.ledger_lock = threading.Lock()
        self.ledger = defaultdict(dict)
        self.gen = "g1"
        self.model = self.settings["config"]["embedding"]["model"]

    def recover(self):
        self.writer.recover()
        state = self.bucket.get("index/active")
        if state:
            self.gen, self.model = state["generation"], state["model"]
        # A slot is also recorded inside the opening receipt, so a restart
        # between its durable commit and publication cannot orphan the token.
        for key in self.bucket.list("views/"):
            self.restore_slot(self.bucket.get(key))
        for key in self.bucket.list("receipts/"):
            row = self.bucket.get(key)
            if not row:
                continue
            self.restore_slot(row.get("opened_view"))
            if row["units"] and row.get("charged_at", row["at"]) is not None:
                self.ledger[row["tenant"]][key] = row
            if row["idempotency_key"]:
                self.receipts[key] = row
        threading.Thread(target=self.persist_receipts, daemon=True).start()

    def restore_slot(self, slot):
        if slot and slot["until"] > now_ms():
            table = self.views[slot["tenant"]]
            number = slot["slot"]
            if number not in table or table[number]["until"] < slot["until"]:
                table[number] = slot

    def save_receipt(self, key, row):
        try:
            self.bucket.put(key, row)
        except (Error, *TRANSPORT):
            with self.pending_lock:
                self.pending_receipts[key] = row
        else:
            with self.pending_lock:
                self.pending_receipts.pop(key, None)

    def complete(self, key):
        with self.guard_receipt(key):
            # A receipt without an idempotency key is not kept in memory across a restart.
            row = self.receipts.get(key) or self.bucket.get(key)
            if row is None or row.get("charged_at", row["at"]) is not None:
                return {}
            completed = {**row, "charged_at":now_ms()}
            if completed["units"]:
                with self.ledger_lock:
                    self.ledger[completed["tenant"]][key] = completed
            self.save_receipt(key, completed)
            if not completed["idempotency_key"]:
                del self.receipts[key]
            else:
                self.receipts[key] = completed
        return {}

    def persist_receipts(self):
        while True:
            time.sleep(.2)
            with self.pending_lock:
                pending = list(self.pending_receipts.items())
            for key, row in pending:
                with self.guard_receipt(key):
                    with self.pending_lock:
                        if self.pending_receipts.get(key) is not row:
                            continue
                    try:
                        self.bucket.put(key, row)
                    except (Error, *TRANSPORT):
                        break
                    with self.pending_lock:
                        del self.pending_receipts[key]

    @contextmanager
    def guard_receipt(self, key):
        with self.receipt_lock:
            lock, count = self.locks.get(key, (threading.Lock(), 0))
            self.locks[key] = lock, count + 1
        try:
            with lock:
                yield
        finally:
            with self.receipt_lock:
                _, count = self.locks[key]
                if count == 1:
                    del self.locks[key]
                else:
                    self.locks[key] = lock, count - 1

    def snapshot_generation(self):
        with self.generation_lock:
            return self.gen, self.model

    def replicas(self):
        return [(shard, replica, host) for shard, hosts in enumerate(self.settings["shards"])
                for replica, host in enumerate(hosts)]

    def sample_replicas(self):
        _, model = self.snapshot_generation()
        def peek(host):
            try:
                return internal(host, "stats", self.app.token, {"embedding_model": model}, timeout=.25)
            except (Error, *TRANSPORT):
                return None
        replicas = self.replicas()
        return {host: state for (_, _, host), state in zip(replicas, self.pool.map(peek, (r[2] for r in replicas)))}

    def topology(self):
        gen, model = self.snapshot_generation()
        states, lag = self.sample_replicas(), self.writer.lag()
        placement = self.settings["placement"]
        shards = defaultdict(list)
        for shard, replica, host in self.replicas():
            pod = host.split(":")[0]
            state = "down" if states[host] is None else "catching_up" if host in lag else "serving"
            actual = states[host]["pod"] if states[host] else pod
            shards[shard].append(dict(pod=actual, worker=placement[pod], state=state))
        return {"embedding_model":model, "index_generation":gen,
                "shards":[dict(shard=number, replicas=items) for number,items in shards.items()],
                "appliers":[dict(pod=self.app.pod, worker=placement["ingest"])]}

    def alerts(self):
        unhealthy = [(str(row["shard"]),) for row in self.topology()["shards"]
                     if any(replica["state"] != "serving" for replica in row["replicas"])]
        active = {("QuarryShardDegraded", shard): {"shard":shard} for shard, in unhealthy}
        now = now_ms()
        if any(now - started >= 3000 for started in self.writer.lag().values()):
            active["QuarryFreshnessLagHigh", ""] = {}
        with self.generation_lock:
            self.alert_times = {key:self.alert_times.get(key, now) for key in active}
            return {"alerts":[dict(name=key[0], state="firing", since_ms=self.alert_times[key], labels=labels)
                              for key, labels in active.items()]}

    def metrics(self):
        rows = []
        states, lag = self.sample_replicas(), self.writer.lag()
        serving = Counter()
        for shard, replica, host in self.replicas():
            status = states[host]
            rows.append(sample("quarry_index_vectors", status["live"] if status else 0,
                               shard=shard, replica=replica, state="live"))
            rows.append(sample("quarry_index_vectors", 0, shard=shard, replica=replica, state="tombstone"))
            serving[shard] += status is not None and host not in lag
        for shard, count in serving.items():
            rows.append(sample("quarry_shard_replicas_serving", count, shard=shard))
        with self.ledger_lock:
            for tenant, ledger in self.ledger.items():
                totals = Counter(dict.fromkeys(UNITS, 0))
                for row in ledger.values():
                    totals.update({unit:int(count) for unit,count in row["units"].items()})
                rows.extend(sample("quarry_billing_units_total", count, tenant=tenant, unit=unit)
                            for unit,count in totals.items())
        rows.extend(histogram("quarry_freshness_lag_seconds", self.writer.freshness))
        rows.append(sample("quarry_purge_pending_versions", 0))
        return {"rows": rows}

    def index_operation(self, kind, body):
        if kind == "rebuild":
            model = body.get("embedding_model")
            if model not in ("hng-128-v1", "hng-128-v2") or set(body) != {"embedding_model"}:
                raise Error("BAD_REQUEST")
        else:
            if body:
                raise Error("BAD_REQUEST")
            _, model = self.snapshot_generation()
        with self.generation_lock:
            if any(row["state"] == "RUNNING" and (row["kind"] == kind or kind == "rebuild")
                   for row in self.operations.values()):
                raise Error("CONFLICT")
            identity = uuid.uuid4().hex
            row = dict(operation_id=identity, kind=kind, state="RUNNING", started_ms=now_ms(),
                       finished_ms=None, embedding_model=model)
            self.operations[identity] = row
        threading.Thread(target=self.run_index_operation, args=(row,), daemon=True).start()
        return dict(operation_id=identity, kind=kind, state="RUNNING")

    def index_status(self, identity):
        with self.generation_lock:
            if identity not in self.operations:
                raise Error("OPERATION_NOT_FOUND")
            return dict(self.operations[identity])

    def run_index_operation(self, row):
        kind, model = row["kind"], row["embedding_model"]
        action = "reindex" if kind == "rebuild" else "compact"
        deadline = time.monotonic() + 180
        def rebuild(host):
            while time.monotonic() < deadline:
                try:
                    internal(host, action, self.app.token, {"embedding_model": model}, timeout=90)
                    return True
                except (Error, *TRANSPORT):
                    time.sleep(.15)
            return False
        state = "FAILED"
        hosts = [host for _, _, host in self.replicas()]
        try:
            if all(list(self.pool.map(rebuild, hosts))):
                if kind == "rebuild":
                    gen = "g" + row["operation_id"]
                    with self.generation_lock:
                        self.bucket.put("index/active", {"generation":gen, "model":model})
                        self.gen, self.model = gen, model
                    state = "SWITCHED"
                else:
                    state = "COMPLETED"
        except (Error, *TRANSPORT):
            pass
        finally:
            with self.generation_lock:
                row.update(state=state, finished_ms=now_ms())

    def usage(self, req):
        tenant, q = req["tenant"],req["query"]
        try:
            a,b = int(q["from"][0]),int(q["to"][0])
            assert a < b and b-a <= 31*86400
        except (ValueError, KeyError, IndexError, AssertionError):
            raise Error("BAD_REQUEST")
        total = dict.fromkeys(UNITS,0)
        with self.ledger_lock:
            for row in self.ledger[tenant].values():
                if a <= row.get("charged_at", row["at"])//1000 < b:
                    for k,v in row["units"].items():
                        total[k] += int(v)
        return {"tenant":tenant,"from":a,"to":b,"units":{k:str(v) for k,v in total.items()}}

    def admit(self, tenant, tokens):
        limit = self.settings["config"]["tenants"][tenant]["quota"]
        with self.quota_lock:
            now = time.monotonic()
            previous, credit = self.rates.get(tenant,(now,limit["burst"]))
            credit = min(limit["burst"], credit + (now-previous)*limit["queries_per_second"])
            if credit < 1:
                error = Error("RATE_LIMITED")
                error.after = max(1,int((1-credit)*1000/limit["queries_per_second"])+1)
                raise error
            if self.inflight[tenant]+tokens > limit["max_inflight_tokens"]:
                raise Error("TOKEN_BUDGET_EXHAUSTED")
            self.rates[tenant] = now,credit-1
            self.inflight[tenant] += tokens

    def execute_query(self, req):
        tenant, token = req["tenant"], req["body"].get("view")
        if token is None:
            return self.query(req)
        # run() holds the tenant's view lock through receipt publication.
        table = self.views[tenant]
        now = now_ms()
        for number in list(table):
            if table[number]["until"] <= now:
                del table[number]
        if token == "new":
            if len(table) >= 2:
                raise Error("VIEW_LIMIT")
            with self.writer.counter_locks[tenant]:
                gen, model = self.snapshot_generation()
                cut = self.writer.serial[tenant]
            slot = dict(tenant=tenant, slot=0 if 0 not in table else 1,
                        cut=cut, generation=gen, model=model, token=secrets.token_urlsafe(32))
        else:
            slot = next((v for v in table.values() if secrets.compare_digest(v["token"], token)), None)
            if slot is None:
                raise Error("INVALID_VIEW")
        result = self.query(req, slot)
        if token == "new":
            slot["until"] = now_ms() + 2_700_000
            result["opened_view"] = slot
        result["body"]["view"] = slot["token"]
        if result.get("events"):
            result["events"][0][1]["view"] = slot["token"]
        result["view_until"] = slot["until"]
        return result

    def fanout(self, req, k, is_answer, view=None):
        tenant, body, deadline, trace = (req[field] for field in ("tenant", "body", "deadline", "trace"))
        generation, model = (self.snapshot_generation() if view is None
                             else (view["generation"], view["model"]))
        payload = {"tenant":tenant, "query":body.get("question",body.get("query")), "filter":body.get("filter",{}),
                   "k": k, "embedding_model": model}
        if view is not None:
            payload["cut"] = view["cut"]
        offset = next(self.indexes)
        lag = self.writer.lag()
        token = self.app.token
        def search(shard, host):
            started = time.time_ns()
            try:
                timeout = max(.001, min(.65, (deadline - now_ms()) / 1000)) if deadline else .65
                rows = internal(host, "search", token, payload, timeout=timeout)["results"]
                self.app.telemetry.span("quarry.embed", trace, started,
                                        {"quarry.embedding_model":model, "quarry.texts":1})
                return rows
            except (Error, *TRANSPORT):
                return None
            finally:
                self.app.telemetry.span("quarry.shard.search", trace, started, {"quarry.shard":shard,
                                        "quarry.pod":host.split(":")[0], "quarry.index_generation":generation,
                                        "quarry.embedding_model":model})
        pending, backups, values = {}, {}, {}
        for shard, hosts in enumerate(self.settings["shards"]):
            healthy = [host for host in hosts if host not in lag]
            if not healthy:
                continue
            ordered = healthy[offset % len(healthy):] + healthy[:offset % len(healthy)]
            pending[self.pool.submit(search, shard, ordered[0])] = shard
            backups[shard] = iter(ordered[1:])
        if pending:
            wait(pending, timeout=max(0, min(.055, (deadline-now_ms())/1000)) if deadline else .055)
        for shard in list(backups):
            members = [future for future, idx in pending.items() if idx == shard]
            if any(f.done() and f.result() is not None for f in members):
                continue
            for host in backups[shard]:
                pending[self.pool.submit(search, shard, host)] = shard
        try:
            while pending:
                remaining = max(0, (deadline - now_ms())/1000) if deadline else .7
                finished, _ = wait(pending, timeout=remaining, return_when=FIRST_COMPLETED)
                if not finished:
                    break
                for future in finished:
                    shard = pending.pop(future, None)
                    if shard is None:
                        continue
                    found = future.result()
                    if found is not None:
                        values[shard] = found
                        for sibling in [f for f, idx in pending.items() if idx == shard]:
                            pending.pop(sibling)
                            sibling.cancel()
        finally:
            for future in pending:
                future.cancel()
        if deadline and now_ms() >= deadline:
            raise Error("DEADLINE_EXCEEDED")
        missing = sorted(set(range(len(self.settings["shards"]))) - values.keys())
        if missing and (is_answer or view is not None):
            raise Error("SHARD_UNAVAILABLE")
        rows = [row for found in values.values() for row in found]
        result = sorted(rows,key=lambda r:(-int(r["score"]),r["collection"],r["chunk_id"]))[:k]
        for i,row in enumerate(result,1):
            row["rank"] = i
        return dict(embedding_model=model,index_generation=generation,partial=bool(missing),missing_shards=missing,results=result)

    def query(self, req, view=None):
        action,body,tenant = req["action"],req["body"],req["tenant"]
        config = self.settings["config"]
        answer = action=="answer"
        limit = body.get("max_tokens",config["generation"]["default_max_tokens"]) if answer else 0
        self.admit(tenant,limit)
        try:
            k = body.get("k",config["generation" if answer else "retrieval"]["default_k"])
            result = self.fanout(req,k,answer,view)
            sources = [(r["collection"],r["doc_id"],r["doc_version"]) for r in result["results"]]
            if not answer:
                return dict(body=result,status=200,units={"embed_queries":"1","retrieve_requests":"1"}, sources=sources)
            payload = dict(body=body,template=body.get("template",config["tenants"][tenant]["default_template"]),max_tokens=limit,
                           request_id=req["request_id"],deadline=req["deadline"],**{k:result[k] for k in ("results","embedding_model","index_generation")})
            hosts = self.settings["generators"]
            offset = next(self.generator_indexes) % len(hosts)
            hosts = hosts[offset:] + hosts[:offset]
            generated = None
            began = time.time_ns()
            for host in hosts:
                remaining = max(.001, (req["deadline"]-now_ms())/1000) if req["deadline"] else 40
                if req["deadline"] and now_ms() >= req["deadline"]:
                    raise Error("DEADLINE_EXCEEDED")
                try:
                    generated = internal(host,"generate",self.app.token,payload,timeout=remaining)
                    break
                except Error as error:
                    if error.code != "UNAVAILABLE":
                        raise
                except (TimeoutError, HTTPException) as error:
                    if req["deadline"] and now_ms() >= req["deadline"]:
                        raise Error("DEADLINE_EXCEEDED", False) from error
                    raise Error("UNAVAILABLE", False) from error
                except OSError:
                    continue
            if generated is None:
                raise Error("UNAVAILABLE", False)
            events = generated["events"]
            meta,done = events[0][1], events[-1][1]
            self.app.telemetry.span("quarry.generate", req["trace"], began,
                                    {"quarry.model":meta["model"], "quarry.template_version":meta["template_version"],
                                     "quarry.prompt_tokens":done["usage"]["prompt_tokens"],
                                     "quarry.completion_tokens":done["usage"]["completion_tokens"],
                                     "simaccel.request_tag":req["request_id"]})
            response = dict(answer="".join(v["text"] for kind,v in events if kind=="token"),**meta,**done)
            return dict(body=response,status=200,events=events if body.get("stream") else None,sources=sources,
                        units=dict(embed_queries="1",answer_requests="1",**{k:str(v) for k,v in done["usage"].items()}))
        finally:
            with self.quota_lock:
                self.inflight[tenant] -= limit

    def check_replay(self, receipt_key, receipt, fingerprint):
        if receipt["fingerprint"] != fingerprint:
            raise Error("IDEMPOTENCY_CONFLICT")
        # Rebuilding an index never revokes a receipt. Expiry and source
        # removal do, even when the affected source was outside the prompt.
        until = receipt["response"].get("view_until")
        if until is not None and until <= now_ms():
            raise Error("REPLAY_EXPIRED")
        for coll,did,version in receipt.get("sources",()):
            current = self.writer.current(receipt["tenant"],coll,did)
            if current != (version, False):
                raise Error("REPLAY_EXPIRED")
        # Rehydrating the stored object in place would later persist plaintext
        # if a gateway re-sends the completion after replay.
        response = dict(json.loads(compact(receipt["response"])),replay=True,completion=receipt_key)
        if receipt["action"]=="retrieve":
            for row in response["body"]["results"]:
                doc = self.bucket.get(doc_key(receipt["tenant"],row["collection"],row["doc_id"]))
                if not doc or doc.get("deleted") or doc["version"] != row["doc_version"]:
                    raise Error("REPLAY_EXPIRED")
                row["text"] = doc["text"].encode()[row["start"]:row["end"]].decode()
        return response

    def run(self, req):
        action,tenant = req["action"],req["tenant"]
        if action=="usage":
            return dict(status=200,body=self.usage(req))
        if action in ("get_document","get_chunk"):
            doc_id = req["doc_id"].split("~")[0]
            doc = self.bucket.get(doc_key(tenant,req["collection"],doc_id))
            if not doc or doc.get("deleted"):
                raise Error("CHUNK_NOT_FOUND" if action=="get_chunk" else "DOCUMENT_NOT_FOUND")
            raw = doc["text"].encode()
            parts = describe(doc,self.settings["config"]["chunk"])
            if action=="get_document":
                value = {k:doc[k] for k in ("collection","doc_id","version","text","labels")}
                value.update(chunks=parts,bytes=len(raw))
            else:
                part = next((p for p in parts if p["chunk_id"]==req["doc_id"]),None)
                if part is None:
                    raise Error("CHUNK_NOT_FOUND")
                data = raw[part["start"]:part["end"]]
                value = dict(collection=doc["collection"],doc_id=doc_id,doc_version=doc["version"],text=data.decode(),
                             embedding_model=self.snapshot_generation()[1],**part)
                if req["query"].get("include")==["vector"]:
                    value["vector_b64"] = hng.vector_b64(self.app.hng.embed(value["embedding_model"],data))
            return dict(status=200,body=value,version=doc["version"])
        key = req["key"]
        receipt_key = "receipts/"+tenant+"/"+hashlib.sha256((("key:"+key) if key else ("op:"+uuid.uuid4().hex)).encode()).hexdigest()
        fingerprint = hashlib.sha256(compact([action,req["path"],req["body"]])).hexdigest()
        view_lock = self.view_locks[tenant] if "view" in req["body"] else nullcontext()
        with self.guard_receipt(receipt_key), view_lock:
            if key:
                receipt = self.receipts.get(receipt_key)
                if receipt and receipt["at"] + 1000*self.settings["config"]["idempotency"]["retention_s"] > now_ms():
                    return self.check_replay(receipt_key,receipt,fingerprint)
            if req["deadline"] and now_ms() >= req["deadline"]:
                raise Error("DEADLINE_EXCEEDED")
            if action in ("ingest","delete"):
                result = self.writer.commit(req)
            else:
                result = self.execute_query(req)
            slot = result.pop("opened_view", None)
            units,sources = result.pop("units"),result.pop("sources",[])
            # Store references for replayed retrievals. Deleted document bytes must not
            # survive in the idempotency store or its historical records.
            stored = json.loads(compact(result))
            if action=="retrieve":
                for row in stored["body"]["results"]:
                    row.pop("text")
            receipt = dict(tenant=tenant,action=action,idempotency_key=key,request_id=req["request_id"],units=units,
                           at=now_ms(),charged_at=None,fingerprint=fingerprint,response=stored,sources=sources)
            if slot:
                # Commit the view and its deduplication record as one object.
                # Keep a bounded metadata-only slot beyond short key retention.
                receipt["opened_view"] = slot
                try:
                    self.bucket.put(receipt_key, receipt)
                except (Error, *TRANSPORT) as exc:
                    raise Error("UNAVAILABLE", False) from exc
                self.restore_slot(slot)
            self.receipts[receipt_key] = receipt
            if slot:
                try:
                    self.bucket.put(f"views/{tenant}/{slot['slot']}", slot)
                except (Error, *TRANSPORT) as exc:
                    raise Error("UNAVAILABLE", False) from exc
            elif action in ("ingest","delete") or "view_until" in result:
                self.save_receipt(receipt_key, receipt)
            result["completion"] = receipt_key
            return result


class Application:
    def __init__(self):
        self.settings = json.loads(Path(os.environ["QUARRY_SETTINGS"]).read_bytes())
        if "credentials" not in self.settings:
            root = Path(os.environ.get("QUARRY_SECRETS","/var/run/quarry"))
            self.settings["credentials"] = {role:(root/role/("secret" if role=="internal" else "token")).read_text()
                                           for role in ("internal","blobstore","operator","health")}
            self.settings["credentials"]["tenants"] = {t:(root/"tenants"/t).read_text() for t in self.settings["config"]["tenants"]}
        self.role = os.environ["QUARRY_ROLE"]
        self.version = int(os.environ.get("QUARRY_VERSION","1"))
        self.pod = os.environ.get("QUARRY_POD", self.role)
        self.service = os.environ.get("QUARRY_SERVICE", self.pod)
        self.token = self.settings["credentials"]["internal"]
        self.bucket = Bucket(self.settings)
        self.telemetry = Telemetry(self.settings, self.service, self.bucket if self.role == "gateway" else None)
        self.hng = hng.load_library(os.environ["HNG_LIB"])
        self.ready = False
        self.errors = {row["code"]:row for row in json.loads(Path(os.environ["ERRORS"]).read_bytes())["codes"]}
        if self.role=="ingest":
            self.coordinator = Coordinator(self)
            self.coordinator.recover()
        if self.role=="shard":
            self.shard = Shard(self.settings,self.hng)
            self.shard_number = number = int(os.environ["QUARRY_SHARD"])
            for key in self.bucket.list("docs/"):
                _,tenant,coll,did = key.split("/")
                if shard_for(tenant,coll,did,len(self.settings["shards"])) == number:
                    doc = self.bucket.get(key)
                    if doc:
                        self.shard.apply(doc)
            active = self.bucket.get("index/active")
            if active:
                self.shard.reindex({"embedding_model":active["model"]})
        if self.role=="generator":
            from generation import Generator
            self.generator = Generator(self.settings,os.environ["TEMPLATES"])
        if self.role=="gateway":
            self.completions = set()
            self.completions_lock = threading.Lock()
            threading.Thread(target=self.finish_completions, daemon=True).start()
        self.ready = True

    def complete(self, key):
        try:
            internal(self.settings["writer"],"complete",self.token,{"key":key},timeout=2)
        except (Error, *TRANSPORT):
            return False
        return True

    def finish_completions(self):
        # An acknowledged operation is charged once the coordinator has recorded its completion. A
        # coordinator that was killed after the response keeps the receipt uncharged, so the gateway
        # repeats the completion until it has been recorded.
        while True:
            time.sleep(.2)
            with self.completions_lock:
                pending = list(self.completions)
            for key in pending:
                if self.complete(key):
                    with self.completions_lock:
                        self.completions.discard(key)

    def private(self,action,body):
        if action == "version":
            return {"pod":self.pod, "binary_version":self.version}
        if self.role == "shard":
            if action in ("search", "reindex", "compact"):
                return getattr(self.shard, action)(body)
            if action == "stats":
                return {"pod":self.pod, **self.shard.stats(body)}
            if action == "apply":
                started = time.time_ns()
                doc, trace = body["doc"], body.get("trace")
                result = self.shard.apply(doc)
                if trace:
                    link = linked(trace, trace["commit"])
                    self.telemetry.span("quarry.index.apply", context(None), started,
                                        {"quarry.shard":self.shard_number, "quarry.pod":self.pod,
                                         "quarry.doc_version":doc["version"]}, parent="", links=[link])
                return result
        if self.role == "ingest":
            coordinator = self.coordinator
            if action == "execute":
                return coordinator.run(body)
            if action == "complete":
                return coordinator.complete(body["key"])
            if action in ("topology", "alerts", "metrics"):
                return getattr(coordinator, action)()
            if action in ("rebuild", "compact"):
                return coordinator.index_operation(action, body)
            if action == "index_status":
                return coordinator.index_status(body["id"])
            if action == "ledger":
                with coordinator.ledger_lock:
                    return {"rows":[{**{k:r[k] for k in ("tenant","idempotency_key","request_id","units")},"op":r["action"]}
                                     for group in coordinator.ledger.values() for r in group.values()]}
        if self.role == "generator" and action == "generate":
            return {"events":self.generator.execute(body)}
        raise Error("NOT_FOUND")

    def admin(self, route, method, body):
        writer = self.settings["writer"]
        if route == "/admin/v1/config" and method == "GET":
            config = self.settings["config"]
            return 200, dict(schema=config["schema"], sha256=hashlib.sha256(compact(config)).hexdigest(), config=config)
        if route == "/admin/v1/version" and method == "GET":
            pods = [{"pod":self.pod, "binary_version":self.version}]
            for host in self.settings.get("services", []):
                if host.split(":")[0] == self.service:
                    continue
                try:
                    pods.append(internal(host,"version",self.token,{},timeout=.25))
                except (Error, *TRANSPORT):
                    continue
            return 200, {"binary_version":self.version, "pods":pods}
        paths = {("GET","/admin/v1/ledger"):"ledger", ("GET","/admin/v1/topology"):"topology",
                 ("GET","/admin/v1/alerts"):"alerts", ("POST","/admin/v1/index/rebuild"):"rebuild",
                 ("POST","/admin/v1/index/compact"):"compact"}
        action = paths.get((method,route))
        if action:
            return (202 if method == "POST" else 200), internal(writer,action,self.token,body)
        prefix = "/admin/v1/index/operations/"
        if route.startswith(prefix) and method == "GET":
            return 200, internal(writer,"index_status",self.token,{"id":route[len(prefix):]})
        raise Error("NOT_FOUND")

    def metrics(self):
        rows = self.telemetry.local_metrics()
        if self.service == self.settings["metrics_primary"]:
            rows += internal(self.settings["writer"],"metrics",self.token,{})["rows"]
        rows.append(sample("process_start_time_seconds", self.telemetry.started, pod=self.pod))
        if not any(row.startswith("quarry_request_duration_seconds_bucket{") for row in rows):
            rows.extend(histogram("quarry_request_duration_seconds", [0] * (len(BUCKETS) + 1), route="admin"))
        return exposition(rows)


class QuarryHTTPServer(ThreadingHTTPServer):
    # Both gateways send /complete after replying, so those connections overlap
    # the next /execute burst. Allow a CPU-limited accept loop to catch up
    # without dropping handshakes at the default five-connection backlog.
    request_queue_size = 128


class Handler(BaseHTTPRequestHandler):
    def log_message(self,*_):
        pass

    def reply(self,status,data=b"",headers=None):
        raw = compact(data) if not isinstance(data,bytes) else data
        self.response_status = status
        self.send_response(status)
        common = {"X-Quarry-Version":str(self.server.app.version),"X-Quarry-Request-Id":self.request_id,
                  "Content-Type":"application/json","Content-Length":str(len(raw)),"Connection":"close"}
        for k,v in {**common,**(headers or {})}.items():
            self.send_header(k,v)
        self.end_headers()
        if raw:
            self.wfile.write(raw)

    def body(self):
        n = int(self.headers.get("Content-Length","0"))
        if n>self.server.app.settings["config"]["ingest"]["max_document_bytes"]+65536 and self.server.app.role=="gateway":
            raise Error("PAYLOAD_TOO_LARGE")
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"), parse_constant=lambda _:(_ for _ in ()).throw(ValueError())) if n else {}
        except (ValueError,UnicodeError):
            raise Error("BAD_REQUEST")

    def serve(self):
        app = self.server.app
        credentials,config = app.settings["credentials"],app.settings["config"]
        url = urlsplit(self.path)
        token = self.headers.get("Authorization","").removeprefix("Bearer ")
        route = unquote(url.path)
        parts = route.strip("/").split("/")
        if app.role == "gateway":
            self.tenant = next((name for name, secret in credentials["tenants"].items() if token == secret), None)
        if route in ("/readyz","/livez"):
            if token!=credentials["health"]:
                raise Error("PERMISSION_DENIED" if token in credentials["tenants"].values() or token==credentials["operator"] else "UNAUTHENTICATED")
            return self.reply(200 if app.ready or route=="/livez" else 503)
        if app.role!="gateway":
            if token!=credentials["internal"]:
                raise Error("UNAUTHENTICATED")
            return self.reply(200,app.private(route.strip("/"),self.body()))
        if route == "/version" and token == credentials["internal"] and self.command == "POST":
            return self.reply(200, app.private("version", {}))
        tenant = self.tenant
        if tenant is None and token not in (credentials["operator"], credentials["health"]):
            raise Error("UNAUTHENTICATED")
        if len(parts) == 5 and parts[:2] == ["v1", "collections"] and parts[3] == "documents":
            self.route = {"PUT":"ingest", "DELETE":"delete", "GET":"get_document"}.get(self.command, "admin")
        elif len(parts) == 5 and parts[:2] == ["v1", "collections"] and parts[3] == "chunks" and self.command == "GET":
            self.route = "get_chunk"
        elif (self.command, route) in (("POST","/v1/retrieve"), ("POST","/v1/answer"), ("GET","/v1/usage")):
            self.route = parts[1]
        if parts[0]=="admin" or route=="/metrics":
            if token!=credentials["operator"]:
                raise Error("PERMISSION_DENIED")
            if route == "/metrics" and self.command == "GET":
                return self.reply(200, app.metrics(), {"Content-Type":"text/plain; version=0.0.4"})
            status, body = app.admin(route, self.command, self.body())
            return self.reply(status, body)
        if not tenant:
            raise Error("PERMISSION_DENIED")
        rid = self.request_id
        required(rid,re.fullmatch(r"[A-Za-z0-9._:/@=+-]{1,64}",rid))
        key = self.headers.get("Idempotency-Key")
        if key is not None:
            required(key,re.fullmatch(r"[A-Za-z0-9._:-]{1,128}",key))
        deadline = self.headers.get("X-Quarry-Deadline-Ms")
        if deadline is not None:
            required(deadline,deadline.isascii() and deadline.isdigit())
            deadline = int(deadline)
            if deadline <= now_ms():
                raise Error("DEADLINE_EXCEEDED")
        previous = session_version(app.token,tenant,self.headers.get("X-Quarry-Session"))
        coll = did = None
        if len(parts)==5 and parts[:2]==["v1","collections"] and parts[3] in ("documents","chunks"):
            coll,did = parts[2],parts[4]
            required(coll,re.fullmatch(r"[a-z][a-z0-9-]{0,62}",coll))
            if parts[3]=="documents":
                required(did,re.fullmatch(r"[A-Za-z0-9._-]{1,128}",did))
                action = {"PUT":"ingest","GET":"get_document","DELETE":"delete"}.get(self.command)
            else:
                action = "get_chunk" if self.command=="GET" else None
        else:
            action = {("POST","/v1/retrieve"):"retrieve",("POST","/v1/answer"):"answer",("GET","/v1/usage"):"usage"}.get((self.command,route))
        if not action:
            raise Error("NOT_FOUND")
        data = self.body()
        if action in ("ingest","delete","retrieve","answer"):
            check_body(action,data,config)
        req = dict(action=action,tenant=tenant,path=route,query=parse_qs(url.query),body=data,collection=coll,doc_id=did,key=key,deadline=deadline,request_id=rid,trace=self.trace)
        try:
            value = internal(app.settings["writer"],"execute",app.token,req,
                             timeout=max(.001,(deadline-now_ms())/1000+.1) if deadline else 60)
        except (Error, *TRANSPORT) as error:
            if deadline and now_ms() >= deadline and (not isinstance(error, Error) or error.code == "UNAVAILABLE"):
                raise Error("DEADLINE_EXCEEDED", False) from None
            if isinstance(error, (ConnectionRefusedError, ConnectionResetError, HTTPException)):
                raise Error("UNAVAILABLE", False) from None
            raise
        body, status = value["body"],value["status"]
        headers = {"X-Quarry-Session":session_token(app.token,tenant,max(previous,int(value.get("version",0))),app.version)}
        if action in ("retrieve","answer") and "view" in body:
            headers["X-Quarry-View"] = body["view"]
        if value.get("replay"):
            headers["Idempotent-Replay"] = "true"
        if action in ("retrieve","answer"):
            headers.update({"X-Quarry-Embedding-Model":body["embedding_model"],"X-Quarry-Index-Generation":body["index_generation"]})
        if action=="answer":
            headers["X-Quarry-Template"] = body["template_version"]
            if data.get("stream"):
                headers["Content-Type"] = "text/event-stream"
                body = b"".join(b"event: "+event.encode()+b"\ndata: "+compact(v)+b"\n\n" for event,v in value["events"])
        self.reply(status,body,headers)
        if value.get("completion") and not app.complete(value["completion"]):
            # The status and complete body have already been sent, so the charge is due. The
            # coordinator rolled or was killed during this request; the completion is repeated.
            with app.completions_lock:
                app.completions.add(value["completion"])

    def respond_error(self,err):
        rule = self.server.app.errors[err.code]
        retryable = err.definite and rule["retryable"] is not False
        headers = {"X-Quarry-Definite":str(err.definite).lower()}
        if rule["status"]==429 or rule["status"]==503 and err.definite:
            headers["Retry-After-Ms"] = str(err.after if err.after is not None else 100)
        body = dict(code=err.code,message=err.code,definite=err.definite,retryable=retryable)
        if self.headers.get("traceparent") and self.trace["parent"]:
            body["trace_id"] = self.trace["trace"]
        self.reply(rule["status"],{"error":body},headers)

    def do_GET(self):
        self.request_id = self.headers.get("X-Quarry-Request-Id",str(uuid.uuid4()))
        self.trace = context(self.headers.get("traceparent"))
        self.tenant, self.route, self.response_status = None, "admin", None
        started = time.time_ns()
        try:
            self.serve()
        except Error as e:
            self.respond_error(e)
        except (BrokenPipeError,ConnectionResetError):
            pass
        except (OSError, TimeoutError):
            self.respond_error(Error("UNAVAILABLE",False))
        except (ValueError,UnicodeError):
            self.respond_error(Error("BAD_REQUEST"))
        except Exception as e:
            print("request failure",type(e).__name__,file=sys.stderr,flush=True)
            self.respond_error(Error("INTERNAL",False))
        finally:
            app = self.server.app
            if app.role == "gateway" and self.response_status is not None:
                app.telemetry.span("quarry.http", self.trace, started,
                                   {"quarry.tenant":self.tenant or "", "quarry.request_id":self.request_id,
                                    "quarry.route":self.route, "http.response.status_code":self.response_status},
                                   ident=self.trace["root"], parent=self.trace["parent"])
                if self.tenant is not None:
                    app.telemetry.request(self.tenant, self.route, self.response_status, (time.time_ns() - started)/1e9)
    do_POST = do_PUT = do_DELETE = do_GET


if __name__=="__main__":
    app = Application()
    server = QuarryHTTPServer((os.environ.get("QUARRY_BIND","0.0.0.0"),int(os.environ.get("QUARRY_PORT","7070"))),Handler)
    server.app = app
    server.serve_forever()
