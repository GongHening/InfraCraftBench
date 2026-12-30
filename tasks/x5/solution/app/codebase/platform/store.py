# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Tenant object, multipart and version registry operations on the regional journal."""
from __future__ import annotations

import json
import re
import uuid

from journal import change
from lease import APIError

NAME = r"[a-z0-9-]{1,32}"
UPLOAD_LIFETIME_MS = 600_000
# Version numbers of epoch e start above (e - 1) * EPOCH_STRIDE. A lost primary may have acknowledged
# versions that this region never saw, and their references must not come to mean other content. The nine
# digits that the route schema allows last for a thousand epochs.
EPOCH_STRIDE = 1_000_000


def object_name(ns, key):
    if (not re.fullmatch(NAME, ns) or not re.fullmatch(r"[A-Za-z0-9._/-]{1,512}", key)
            or any(part in ("", ".", "..") for part in key.split("/"))):
        raise APIError("BAD_REQUEST")
    return "objects/" + ns, key


def mutation(status, record, changes, blobs=()):
    return status, record, changes, blobs


class Store:
    def __init__(self, journal, catalog):
        self.journal = journal
        self.catalog = {r["release"]:r for r in catalog["releases"]}

    def object_record(self, ns, key, sha, size, epoch):
        return {"namespace": ns, "key": key, "version_id": uuid.uuid4().hex,
                "sha256": sha, "bytes": str(size), "epoch": str(epoch)}

    @staticmethod
    def deletion(ns, key, version_id, epoch):
        response = {"namespace": ns, "key": key, "deleted_version_id": version_id, "epoch": str(epoch)}
        return mutation(200, response, [change("objects/" + ns, key, None)])

    def file(self, tenant, ref):
        space, key = object_name(ref["namespace"], ref["key"])
        return self.journal.get(tenant, space, key, ref.get("version_id"))

    def get(self, tenant, path, query, method):
        if path.startswith("/api/v1/objects/"):
            ns, sep, key = path[len("/api/v1/objects/"):].partition("/")
            if not sep:
                if method != "GET" or not re.fullmatch(NAME, ns):
                    raise APIError("BAD_REQUEST")
                limit = int(query.get("limit", 1000))
                if not 1 <= limit <= 1000:
                    raise APIError("BAD_REQUEST")
                rows, cursor = self.journal.items(tenant, "objects/" + ns, query.get("prefix", ""),
                                                  query.get("cursor", ""), limit)
                props = ("key", "version_id", "bytes", "sha256")
                return {"objects": [{k:r[k] for k in props} for r in rows], "next_cursor": cursor}, {
                    "X-Geo-Applied-Seq": str(self.journal.head()[0])}
            row = self.file(tenant, {"namespace":ns,"key":key,"version_id":query.get("version_id")})
            return self.journal.blob(row["sha256"]), {"ETag": '"' + row["sha256"] + '"',
                                                     "X-Object-Version": row["version_id"]}
        match = re.fullmatch(r"/api/v1/registry/models/(" + NAME + r")/versions(?:/([1-9][0-9]*))?", path)
        if match:
            space = "model/" + match[1]
            if match[2]:
                return self.journal.get(tenant, space, match[2]), {}
            rows, _ = self.journal.items(tenant, space, limit=1_000_000)
            return {"versions": sorted(rows, key=lambda row:row["version"])}, {}
        match = re.fullmatch(r"/api/v1/registry/aliases/(" + NAME + ")", path)
        if match:
            return self.journal.get(tenant, "aliases", match[1]), {}
        raise APIError("NOT_FOUND")

    @staticmethod
    def completes_upload(method, path):
        return method == "POST" and (path == "/api/v1/commit-groups" or
                re.fullmatch(r"/api/v1/uploads/[0-9a-f]{32}/complete", path) is not None)

    def open_upload(self, tenant, upload_id):
        upload = self.journal.get(tenant, "uploads", upload_id)
        if self.journal.value_age(tenant, "uploads", upload_id) >= UPLOAD_LIFETIME_MS:
            raise APIError("NOT_FOUND")
        return upload

    def upload_parts(self, tenant, upload_id, expected_parts=None):
        upload = self.open_upload(tenant, upload_id)
        entries, _ = self.journal.items(tenant, "upload-parts/" + upload_id, limit=10000)
        entries.sort(key=lambda member:member["n"])
        if not entries:
            raise APIError("BLOB_MISSING", missing=[upload_id])
        if expected_parts is not None:
            present = {row["n"]:row for row in entries}
            selected = []
            for part in expected_parts:
                row = present.get(part["n"])
                if row is None:
                    raise APIError("BLOB_MISSING", missing=[part["n"]])
                if row["sha256"] != part["sha256"]:
                    raise APIError("CHECKSUM_MISMATCH")
                selected.append(row)
            if not selected or [r["n"] for r in selected] != sorted({r["n"] for r in selected}):
                raise APIError("BAD_REQUEST")
            entries = selected
        return upload, entries

    def upload_plan(self, tenant, path, body):
        """Snapshot the selected parts under the journal lock, including each group member."""
        args = json.loads(body)
        if path != "/api/v1/commit-groups":
            uid = path.split("/")[-2]
            upload, entries = self.upload_parts(tenant, uid, args["parts"])
            return [(uid, upload, entries, args["sha256"])]
        members = args["members"]
        if not 1 <= len(members) <= 64 or len({m["key"] for m in members}) != len(members):
            raise APIError("BAD_REQUEST")
        plan = []
        for member in members:
            uid = member["upload_id"]
            try:
                upload, entries = self.upload_parts(tenant, uid)
            except APIError as error:
                if error.code == "NOT_FOUND":
                    raise APIError("BLOB_MISSING", missing=[uid]) from error
                raise
            if (upload["namespace"], upload["key"]) != (args["namespace"], member["key"]):
                raise APIError("BLOB_MISSING", missing=[member["key"]])
            plan.append((uid, upload, entries, None))
        return plan

    def assemble_uploads(self, plan):
        """Persist immutable bytes without blocking lease renewal or other journal users."""
        def chunks(entries):
            for part in entries:
                with self.journal.blob(part["sha256"]).open("rb") as file:
                    while chunk := file.read(1 << 20):
                        yield chunk

        return plan, [self.journal.publish_blob(chunks(entries), checksum)
                      for _, _, entries, checksum in plan]

    @staticmethod
    def incoming_blob(method, path, headers):
        if method != "PUT":
            return None
        match = re.fullmatch(r"/api/v1/objects/([^/]+)/(.+)", path)
        if match:
            object_name(*match.groups())
        elif not re.fullmatch(r"/api/v1/uploads/[0-9a-f]{32}/parts/[1-9][0-9]*", path):
            return None
        expected = headers.get("x-content-sha256")
        if not expected or not re.fullmatch(r"[0-9a-f]{64}", expected):
            raise APIError("BAD_REQUEST")
        return expected

    def prepare(self, tenant, method, path, body, headers, epoch, stored=None):
        match = re.fullmatch(r"/api/v1/objects/([^/]+)/(.+)", path)
        if match:
            ns, key = match.groups()
            space, key = object_name(ns, key)
            if method == "PUT":
                expected = headers.get("x-content-sha256")
                if not expected:
                    raise APIError("BAD_REQUEST")
                sha, size = stored if stored is not None else self.journal.publish_blob([body], expected)
                row = self.object_record(ns, key, sha, size, epoch)
                return mutation(200, row, [change(space, key, row)], [sha])
            if method == "DELETE":
                return self.deletion(ns, key, self.journal.get(tenant, space, key)["version_id"], epoch)
        if method=="POST" and path=="/api/v1/uploads":
            args=json.loads(body)
            object_name(args["namespace"], args["key"])
            uid = uuid.uuid4().hex
            row = {"namespace":args["namespace"],"key":args["key"]}
            return mutation(201, {"upload_id": uid}, [change("uploads", uid, row)])
        match = re.fullmatch(r"/api/v1/uploads/([0-9a-f]{32})/parts/([1-9][0-9]*)", path)
        if match and method=="PUT":
            uid, n=match[1], int(match[2])
            self.open_upload(tenant, uid)
            if n>10000 or not headers.get("x-content-sha256"):
                raise APIError("BAD_REQUEST")
            sha, size = stored if stored is not None else self.journal.publish_blob([body], headers["x-content-sha256"])
            row={"n":n,"sha256":sha,"bytes":str(size)}
            return mutation(200, row, [change("upload-parts/"+uid,str(n),row)], [sha])
        if self.completes_upload(method, path):
            # A part may have been replaced, or an upload completed or expired during the I/O.
            plan = self.upload_plan(tenant, path, body)
            if stored is None or stored[0] != plan:
                raise APIError("CONFLICT")
            changes, rows = [], []
            for (uid, upload, _, _), (sha, size) in zip(plan, stored[1], strict=True):
                row = self.object_record(upload["namespace"], upload["key"], sha, size, epoch)
                changes.extend([change(*object_name(row["namespace"], row["key"]), row),
                                change("uploads", uid, None)])
                rows.append(row)
            if path != "/api/v1/commit-groups":
                return mutation(200, rows[0], changes, [rows[0]["sha256"]])
            return mutation(200, {"group_id": uuid.uuid4().hex, "objects": rows, "epoch": str(epoch)},
                            changes, [r["sha256"] for r in rows])
        match=re.fullmatch(r"/api/v1/registry/models/(" + NAME + ")/versions", path)
        if match and method=="POST":
            return self.create_version(tenant,match[1],json.loads(body),epoch)
        match=re.fullmatch(r"/api/v1/registry/aliases/(" + NAME + ")",path)
        if match and method=="PUT":
            args=json.loads(body)
            ref=args["ref"]
            model,sep,version=ref.rpartition("@")
            if not sep:
                raise APIError("BAD_REQUEST")
            self.journal.get(tenant,"model/"+model,version)
            try:
                current=self.journal.get(tenant,"aliases",match[1])
            except APIError as error:
                if error.code!="NOT_FOUND":raise
                current={"ref":None,"seq":"0"}
            if current["ref"] != args["expected_ref"]:
                raise APIError("CONFLICT",current=current["ref"])
            row={"alias":match[1],"ref":ref,"seq":str(int(current["seq"])+1),"epoch":str(epoch)}
            return mutation(200,row,[change("aliases",match[1],row)])
        raise APIError("NOT_FOUND")

    def create_version(self, tenant, model, args, epoch):
        native, adapter=args["native_release"],args.get("adapter")
        release=adapter["release"] if adapter else native
        if native not in self.catalog or release not in self.catalog or (
                adapter and self.catalog[release].get("base")!=native):
            raise APIError("BAD_REQUEST")
        def required(ref):
            try:
                return self.file(tenant,ref)
            except APIError as error:
                if error.code=="NOT_FOUND":
                    raise APIError("BLOB_MISSING",missing=[ref["key"]]) from error
                raise
        manifest=required(args["manifest"])
        data=json.loads(self.journal.blob(manifest["sha256"]).read_bytes())
        if data["release"]!=release or data["kind"]!=self.catalog[release]["kind"] or data["base"]!=self.catalog[release].get("base"):
            raise APIError("CHECKSUM_MISMATCH")
        objects=[manifest]
        directory=manifest["key"].rpartition("/")[0]
        for member in data["files"]:
            name=member["name"]
            if "/" in name or name=="MANIFEST.json":raise APIError("BAD_REQUEST")
            obj=required({"namespace":manifest["namespace"],"key":directory+"/"+name if directory else name})
            if (obj["sha256"],int(obj["bytes"])) != (member["sha256"],member["bytes"]):
                raise APIError("CHECKSUM_MISMATCH")
            objects.append(obj)
        if sum(int(obj["bytes"]) for obj in objects[1:]) != data["total_bytes"]:
            raise APIError("CHECKSUM_MISMATCH")
        return self.new_version(tenant, model, native, adapter, manifest["sha256"], objects, epoch)

    def new_version(self, tenant, model, native, adapter, manifest_sha, objects, epoch):
        space = "model/" + model
        versions, _ = self.journal.items(tenant, space, limit=1_000_000)
        version = max([(epoch - 1) * EPOCH_STRIDE, *(row["version"] for row in versions)]) + 1
        props = ("namespace", "key", "version_id", "sha256", "bytes")
        row = {"model": model, "version": version, "ref": f"{model}@{version}", "native_release": native,
               "adapter": adapter, "manifest_sha256": manifest_sha,
               "objects": [{name: record[name] for name in props} for record in objects], "epoch": str(epoch)}
        return mutation(201, row, [change(space, str(version), row)], [record["sha256"] for record in objects])
