# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Probe the advertised NodePorts from a different worker node."""

import http.client
import json
import sys
import time

host = sys.argv[1]
ports = [int(value) for value in sys.argv[3:]]
deadline = time.monotonic() + int(sys.argv[2])
while time.monotonic() < deadline:
    healthy = True
    for port in ports:
        connection = http.client.HTTPConnection(host, port, timeout=1)
        try:
            connection.request("GET", "/readyz")
            response = connection.getresponse()
            body = json.load(response)
            healthy &= response.status == 200 and isinstance(body, dict) and body.get("ready") is True
        except (OSError, ValueError, http.client.HTTPException):
            healthy = False
        finally:
            connection.close()
    if healthy:
        sys.exit(0)
    time.sleep(0.25)
sys.exit(1)
