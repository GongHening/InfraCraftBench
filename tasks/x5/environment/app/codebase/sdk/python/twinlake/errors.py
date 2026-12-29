# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Error model of the Twinlake API (geo-api.md section 2) and the SDK's local codes (sdk.md section 5)."""
from __future__ import annotations

import json
from dataclasses import dataclass, field

# code -> (allowed HTTP statuses, definite, retryable)
SERVER_CODES = {
    "BAD_REQUEST": ({400}, True, False),
    "UNAUTHENTICATED": ({401}, True, False),
    "PERMISSION_DENIED": ({403}, True, False),
    "NOT_FOUND": ({404}, True, False),
    "VERSION_NOT_IN_REGION": ({404}, True, True),
    "CONFLICT": ({409}, True, False),
    "EPOCH_MISMATCH": ({409}, True, False),
    "SWITCHOVER_PRECONDITION": ({409}, True, True),
    "RESYNC_INCOMPLETE": ({409}, True, True),
    "PRIMARY_ALIVE": ({409}, True, False),
    "PAYLOAD_TOO_LARGE": ({413}, True, False),
    "REGION_NOT_PRIMARY": ({421}, True, True),
    "CHECKSUM_MISMATCH": ({422}, True, False),
    "BLOB_MISSING": ({422}, True, False),
    "QUOTA_EXCEEDED": ({429}, True, False),
    "OVERLOADED": ({429}, True, True),
    "SWITCHOVER_IN_PROGRESS": ({503}, True, True),
    "REGION_FENCED": ({503}, True, True),
    "NOT_SERVING": ({503}, True, True),
    "UNAVAILABLE": ({503}, False, True),
    "TIMEOUT": ({504}, False, True),
}

LOCAL_CODES = {
    "CONNECTION_REFUSED": (True, True),
    "CONNECTION_LOST": (False, True),
    "DEADLINE_EXCEEDED": (False, True),
    "UNEXPECTED_RESPONSE": (False, False),
    "NO_ROUTE": (True, True),
}


@dataclass
class TwinlakeError(Exception):
    code: str
    definite: bool
    retryable: bool
    http_status: int | None = None
    region: str | None = None
    epoch: str | None = None
    message: str = ""
    extra: dict = field(default_factory=dict)

    def __str__(self) -> str:
        return "%s (status=%s region=%s): %s" % (self.code, self.http_status, self.region, self.message)

    def as_dict(self) -> dict:
        return {"code": self.code, "definite": self.definite, "retryable": self.retryable,
                "http_status": self.http_status, "region": self.region, "epoch": self.epoch}


def local_error(code: str, region: str | None = None, message: str = "") -> TwinlakeError:
    definite, retryable = LOCAL_CODES[code]
    return TwinlakeError(code, definite, retryable, None, region, None, message)


def from_response(status: int, headers: dict, body: bytes, region: str | None) -> TwinlakeError:
    """Map a non-2xx response to an error. Unknown or malformed bodies become UNEXPECTED_RESPONSE."""
    header_epoch = headers.get("x-geo-epoch")
    try:
        document = json.loads(body.decode("utf-8"))
        error = document["error"]
        code = error["code"]
        if not isinstance(code, str) or code not in SERVER_CODES:
            raise ValueError("unknown code")
        statuses, definite, retryable = SERVER_CODES[code]
        if status not in statuses:
            raise ValueError("code does not match status")
        if error.get("definite") is not definite or error.get("retryable") is not retryable:
            raise ValueError("classification differs from the contract")
        epoch = error.get("epoch", header_epoch)
        extra = {k: v for k, v in error.items() if k not in ("code", "message", "definite", "retryable", "region", "epoch")}
        return TwinlakeError(code, definite, retryable, status, headers.get("x-geo-region", region),
                             epoch if isinstance(epoch, str) else header_epoch, str(error.get("message", "")), extra)
    except (ValueError, KeyError, TypeError, UnicodeDecodeError) as exc:
        return TwinlakeError("UNEXPECTED_RESPONSE", False, False, status, region, header_epoch, str(exc))
