# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Tiny HTTP client for the brambled local API."""
import json
import urllib.error
import urllib.parse
import urllib.request

from .errors import BrambleError


class DaemonClient:
    def __init__(self, base_url, timeout_s=10.0):
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s

    def _request(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.base_url + path, data=data, method=method,
                                         headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as response:
                raw = response.read()
                return response.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as error:
            raw = error.read()
            try:
                payload = json.loads(raw) if raw else None
            except ValueError:
                payload = None
            return error.code, payload
        except (urllib.error.URLError, OSError) as error:
            raise BrambleError(f"daemon {self.base_url} unreachable: {error}") from error

    def version(self, model, version):
        path = "/v1/versions/{}/{}".format(urllib.parse.quote(model, safe=""), urllib.parse.quote(version, safe=""))
        status, payload = self._request("GET", path)
        if status == 404:
            raise BrambleError(f"{model}/{version} is not known to this node", status=404)
        if status != 200 or not isinstance(payload, dict):
            raise BrambleError(f"daemon answered {status} for {model}/{version}", status=status)
        return payload

    def pin(self, model, version, holder):
        status, _ = self._request("POST", "/v1/pins", {"model": model, "version": version, "holder": holder})
        return status == 201

    def unpin(self, holder):
        status, _ = self._request("DELETE", "/v1/pins/" + urllib.parse.quote(holder, safe=""))
        return status in (204, 404)
