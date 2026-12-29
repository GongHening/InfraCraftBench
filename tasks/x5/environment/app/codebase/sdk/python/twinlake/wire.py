# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Wire helpers: canonical decimal integers, digests and route document parsing."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass

_U64 = re.compile(r"(0|[1-9][0-9]{0,19})")
_I64 = re.compile(r"(0|-?[1-9][0-9]{0,18})")
REGIONS = ("east", "west")
U64_MAX = 2 ** 64 - 1


def parse_u64(text) -> int:
    """Parse a canonical unsigned 64-bit decimal string exactly (never through float)."""
    if not isinstance(text, str) or not _U64.fullmatch(text):
        raise ValueError("not a canonical unsigned decimal: %r" % (text,))
    value = int(text)
    if value > U64_MAX:
        raise ValueError("unsigned 64-bit overflow")
    return value


def parse_i64(text) -> int:
    if not isinstance(text, str) or not _I64.fullmatch(text):
        raise ValueError("not a canonical signed decimal: %r" % (text,))
    value = int(text)
    if not -2 ** 63 <= value < 2 ** 63:
        raise ValueError("signed 64-bit overflow")
    return value


def canonical_json(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class AliasEntry:
    ref: str | None
    weight: int
    serving: bool


@dataclass(frozen=True)
class RouteDocument:
    epoch: int
    primary: str
    issued_by: str
    ttl_ms: int
    api: dict            # region -> list of base URLs
    healthy: dict        # region -> bool
    accepting_writes: dict
    aliases: dict        # alias -> {region: AliasEntry}

    def region_of(self, url: str) -> str | None:
        for region, urls in self.api.items():
            if any(url.startswith(base.rstrip("/")) for base in urls):
                return region
        return None


def parse_route_document(document) -> RouteDocument:
    """Validate the structure of routes.schema.json; raises ValueError on any deviation."""
    if not isinstance(document, dict) or document.get("format") != "twl-routes-v1":
        raise ValueError("not a twl-routes-v1 document")
    epoch = parse_u64(document["epoch"])
    if epoch == 0:
        raise ValueError("epoch 0 is invalid")
    primary, issued_by, ttl = document["primary"], document["issued_by"], document["ttl_ms"]
    if primary not in REGIONS or issued_by not in REGIONS:
        raise ValueError("unknown region")
    if type(ttl) is not int or not 500 <= ttl <= 5000:
        raise ValueError("ttl_ms outside [500, 5000]")
    api, healthy, writes = {}, {}, {}
    for region in REGIONS:
        entry = document["regions"][region]
        urls = entry["api"]
        if not isinstance(urls, list) or not urls or not all(isinstance(u, str) and u.startswith("http") for u in urls):
            raise ValueError("region api must be a nonempty URL list")
        if type(entry["healthy"]) is not bool or type(entry["accepting_writes"]) is not bool:
            raise ValueError("region flags must be booleans")
        api[region], healthy[region], writes[region] = list(urls), entry["healthy"], entry["accepting_writes"]
    aliases = {}
    for alias, per_region in document["aliases"].items():
        aliases[alias] = {}
        for region in REGIONS:
            item = per_region[region]
            weight, serving = item["weight"], item["serving"]
            if type(weight) is not int or not 0 <= weight <= 100 or type(serving) is not bool:
                raise ValueError("alias entry weight/serving")
            aliases[alias][region] = AliasEntry(item.get("ref"), weight, serving)
    return RouteDocument(epoch, primary, issued_by, ttl, api, healthy, writes, aliases)
