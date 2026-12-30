# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Append API readiness and authentication smoke checks to the component JUnit XML."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET


def request(base, path, token=None):
    headers = {'Authorization': 'Bearer ' + token} if token else {}
    try:
        with urlopen(Request(base + path, headers=headers), timeout=10) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('endpoints', type=Path)
    parser.add_argument('junit', type=Path)
    args = parser.parse_args()
    settings = json.loads(args.endpoints.read_text())
    base = settings['api_url'].rstrip('/')
    token = (args.endpoints.parent / settings['api_token_file']).read_text().strip()
    junit = ET.parse(args.junit)
    suite = junit.getroot()
    checks = [
        ('ready', '/readyz', None, lambda code, body: code == 200 and body == {'ready': True}),
        ('anonymous_denied', '/v1/jobs', None, lambda code, body: code == 401 and body['error']['code'] == 'UNAUTHENTICATED'),
        ('authenticated_jobs', '/v1/jobs?limit=1', token,
         lambda code, body: code == 200 and isinstance(body['items'], list) and 'next_cursor' in body),
    ]
    failed = 0
    for name, path, credential, expect in checks:
        started = time.monotonic()
        try:
            code, body = request(base, path, credential)
            valid = expect(code, body)
            detail = f'unexpected HTTP {code} response shape'
        except (OSError, URLError, ValueError, TypeError, KeyError) as error:
            valid = False
            detail = type(error).__name__
        row = ET.SubElement(suite, 'testcase', classname='x3-platform', name=name, time=f'{time.monotonic()-started:.3f}')
        if not valid:
            ET.SubElement(row, 'failure', message=detail)
            failed += 1
    suite.set('tests', str(int(suite.get('tests', '0')) + len(checks)))
    suite.set('failures', str(int(suite.get('failures', '0')) + failed))
    junit.write(args.junit, encoding='utf-8', xml_declaration=True)
    return int(bool(failed))


if __name__ == '__main__':
    raise SystemExit(main())
