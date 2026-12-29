#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small authored existing-API regression set; no incident thresholds here."""
import argparse
import json
import os
from pathlib import Path
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoints", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--api-key", default=os.environ.get("S2_API_KEY", "sk-cinder-dev-bench"))
    args = parser.parse_args()
    base = "http://" + json.loads(args.endpoints.read_text())["services"]["llm"][0]
    suite = ET.Element("testsuite", name="cinder-existing-api")
    def request(body, authorized=True):
        headers = {"Content-Type": "application/json"}
        if authorized:
            headers["Authorization"] = "Bearer " + args.api_key
        try:
            with urllib.request.urlopen(urllib.request.Request(base + "/v1/chat/completions", data=json.dumps(body).encode(), headers=headers), timeout=30) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            return error.code, error.read()
    def run(name, check):
        case = ET.SubElement(suite, "testcase", name=name)
        try:
            check()
        except Exception as error:
            ET.SubElement(case, "failure", message=str(error))
    body = dict(model="sim-7b-v1", messages=[dict(role="user", content="Hello")], seed=17, temperature=0, max_tokens=16)
    def normal():
        status, raw = request(body)
        assert status == 200
        response = json.loads(raw)
        assert response["choices"][0]["finish_reason"] in ("stop", "length")
        usage = response["usage"]
        assert 1 <= usage["completion_tokens"] <= 16
        assert usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"]
        second = json.loads(request(body)[1])
        assert response["choices"] == second["choices"]
    def streaming():
        status, raw = request(dict(body, stream=True, stream_options=dict(include_usage=True)))
        assert status == 200 and raw.endswith(b"data: [DONE]\n\n")
        events = [json.loads(line[6:]) for line in raw.splitlines() if line.startswith(b"data: ") and line != b"data: [DONE]"]
        text = "".join(c["delta"].get("content", "") for event in events for c in event.get("choices", []))
        assert text == json.loads(request(body)[1])["choices"][0]["message"]["content"]
    def auth():
        assert request(body, False)[0] == 401
    def invalid():
        assert request(dict(body, max_tokens=0))[0] == 400
        assert request(dict(body, model="missing"))[0] == 404
    for name, check in (("normal-and-repeat", normal), ("SSE-equivalence", streaming), ("authentication", auth), ("invalid-input", invalid)):
        run(name, check)
    suite.set("tests", str(len(suite)))
    suite.set("failures", str(len(suite.findall(".//failure"))))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(suite).write(args.out, encoding="utf-8", xml_declaration=True)
    return 1 if suite.findall(".//failure") else 0


if __name__ == "__main__":
    raise SystemExit(main())
