# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Monotonic route cache and serving-region selection."""
from __future__ import annotations

import json
import time

from . import transport
from .errors import TwinlakeError, local_error
from .wire import RouteDocument, parse_route_document


def fetch_document(base_url: str, api_key: str, timeout_s: float) -> RouteDocument | None:
    """GET /geo/v1/routes from one base URL; None when the URL does not yield a valid document."""
    outcome = transport.request("GET", base_url.rstrip("/") + "/geo/v1/routes",
                                {"Authorization": "Bearer " + api_key, "Accept": "application/json"}, None, timeout_s)
    if not outcome.complete or outcome.status != 200:
        return None
    try:
        return parse_route_document(json.loads(outcome.body.decode("utf-8")))
    except (ValueError, KeyError, TypeError, UnicodeDecodeError):
        return None


class RouteCache:
    """Holds the client's current route document."""

    def __init__(self, seeds: list[str], api_key: str, rng):
        if not seeds:
            raise ValueError("at least one seed endpoint is required")
        self.seeds = list(seeds)
        self.api_key = api_key
        self.rng = rng
        self.document: RouteDocument | None = None
        self.refresh_at = 0.0

    def current(self, deadline: float) -> RouteDocument:
        """Return the document to use for the next attempt, bootstrapping or refreshing as sdk.md requires."""
        cached = self.document
        if cached is not None and time.monotonic() < self.refresh_at:
            return cached
        endpoints = []
        if cached is not None:
            peer = "west" if cached.primary == "east" else "east"
            endpoints.extend(cached.api[cached.primary] + cached.api[peer])
        for url in dict.fromkeys(endpoints + self.seeds):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            doc = fetch_document(url, self.api_key, remaining)
            if doc is None or cached is not None and doc.epoch < cached.epoch:
                continue
            self.document = doc
            self.refresh_at = time.monotonic() + doc.ttl_ms / 1000
            return doc
        if cached is None:
            raise self.no_route()
        self.refresh_at = time.monotonic() + cached.ttl_ms / 2000
        return cached

    def invalidate(self) -> None:
        self.refresh_at = 0.0

    def primary_url(self, deadline: float) -> tuple[str, str]:
        doc = self.current(deadline)
        return doc.primary, doc.api[doc.primary][0]

    def pick_serving(self, model: str | None, exclude: set[str], deadline: float) -> tuple[str, str]:
        doc = self.current(deadline)
        weights = {}
        for region in doc.api:
            if region in exclude:
                continue
            if model is not None and "@" not in model:
                entry = doc.aliases.get(model, {}).get(region)
                if entry is not None and entry.serving:
                    weights[region] = entry.weight
            elif doc.healthy[region]:
                weights[region] = 1
        if not weights:
            raise self.no_route()
        regions = list(weights)
        region = self.rng.choices(regions, list(weights.values()) if any(weights.values()) else None)[0]
        return region, doc.api[region][0]

    def no_route(self) -> TwinlakeError:
        return local_error("NO_ROUTE", message="no route document could be obtained")
