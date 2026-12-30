# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""HTTP client of the loader: JSON calls to the coordinator and validated WSB2 fetches from a worker."""
import http.client
import json
import struct
import urllib.parse
import urllib.request
import zlib

from .fallback import SAMPLE_TOKENS

# Refused, reset, late and short responses. urllib's HTTPError for a status other than 2xx is an OSError too.
NETWORK_ERRORS = (OSError, http.client.HTTPException)
RECORD = struct.Struct(f"<QH{SAMPLE_TOKENS}HI")


class WrongPlan(ValueError):
    """An intact response that belongs to another plan than the one asked for."""


def call(url, data=None, timeout=.5):
    """The body of a GET, or of a POST when there is data."""
    body = None if data is None else json.dumps(data).encode()
    with urllib.request.urlopen(url, body, timeout=timeout) as response:
        return response.read()


def fetch(worker_url, plan_id, sids, timeout):
    """Token rows of `sids` in this order. Raises unless the whole response is intact and of this plan."""
    query = urllib.parse.urlencode({"plan": plan_id, "sids": ",".join(map(str, sids))}, safe=",")
    with urllib.request.urlopen(f"{worker_url}/v1/fetch?{query}", timeout=timeout) as response:
        payload = response.read()
        plans = response.headers.get_all("X-Wren-Plan")
    # Equal ids can name other tokens in another plan, and both checksums of such a frame are right.
    if plans != [plan_id]:
        raise WrongPlan("the response belongs to another plan")
    return decode(payload, sids)


def decode(data, sids):
    if (len(data) != 16 + RECORD.size * len(sids) or data[:4] != b"WSB2" or data[-8:-4] != b"WEND"
            or data[4:8] != struct.pack("<I", len(sids)) or data[-4:] != struct.pack("<I", zlib.crc32(data[:-4]))):
        raise ValueError("invalid WSB2 envelope")
    rows = []
    for n, expected in enumerate(sids):
        offset = 8 + n * RECORD.size
        sid, count, *tokens, checksum = RECORD.unpack_from(data, offset)
        if ((sid, count) != (expected, SAMPLE_TOKENS)
                or checksum != zlib.crc32(data[offset:offset + RECORD.size - 4])):
            raise ValueError("invalid WSB2 record")
        rows.append(tokens)
    return rows


def retry_after(error):
    """Seconds that a 429 or 503 response asks to wait."""
    try:
        return max(0., float(error.headers["Retry-After"]))
    except (TypeError, ValueError):
        return 1.
