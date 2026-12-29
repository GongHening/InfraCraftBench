# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Route documents: fetching is provided, caching and selection policy are not.

sdk.md sections 3 and 4 define bootstrap, refresh, rate limits, invalidation, epoch monotonicity and weighted
region choice. Implementing that policy is part of the task; the methods below fail explicitly until then.
"""
from __future__ import annotations

import json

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

    def current(self, deadline: float) -> RouteDocument:
        """Return the document to use for the next attempt, bootstrapping or refreshing as sdk.md requires."""
        raise NotImplementedError("route caching and refresh (sdk.md section 3) are not implemented")

    def invalidate(self) -> None:
        raise NotImplementedError("route invalidation (sdk.md section 3) is not implemented")

    def primary_url(self, deadline: float) -> tuple[str, str]:
        """(region, base URL) of the primary for a mutation."""
        raise NotImplementedError("mutation routing (sdk.md section 4) is not implemented")

    def pick_serving(self, model: str, exclude: set[str], deadline: float) -> tuple[str, str]:
        """(region, base URL) for an inference or read attempt, weighted by the route document."""
        raise NotImplementedError("weighted serving-region choice (sdk.md section 4) is not implemented")

    def no_route(self) -> TwinlakeError:
        return local_error("NO_ROUTE", message="no route document could be obtained")
