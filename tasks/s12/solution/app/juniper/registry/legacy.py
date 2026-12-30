# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The adapters of the single-tenant registry, which the tenant catalog takes over."""
import json
import sqlite3
from contextlib import closing

ARTIFACT = ("release", "blob_prefix", "manifest_sha256")


def legacy_adapters(database, seed):
    """[{name, latest, versions}] from that registry's database, or from the seed file if this deployment has none."""
    if not database.exists():
        return [{"name": entry["name"], "latest": entry["version"],
                 "versions": [{"version": entry["version"], "deleted": False,
                               **{key: entry.get(key, "") for key in ARTIFACT}}]}
                for entry in json.loads(seed.read_text())]
    with closing(sqlite3.connect(database)) as db:
        db.row_factory = sqlite3.Row
        versions = {}
        for row in db.execute("SELECT name, version, deleted, release, blob_prefix, manifest_sha256 FROM versions"
                              " ORDER BY name, version"):
            versions.setdefault(row["name"], []).append(dict(row))
        return [{"name": name, "latest": latest, "versions": versions.get(name, [])}
                for name, latest in db.execute("SELECT name, latest FROM adapters WHERE latest IS NOT NULL")]
