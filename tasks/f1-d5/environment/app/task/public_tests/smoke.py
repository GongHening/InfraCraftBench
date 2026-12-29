# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small black-box public smoke suite; exceptions produce failed JUnit cases."""
import argparse
import json
from pathlib import Path
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'support'))
import kvp

def main():
 ap=argparse.ArgumentParser();ap.add_argument('--endpoints',required=True);ap.add_argument('--out',required=True);ap.add_argument('--time-limit',type=int,default=1800);a=ap.parse_args()
 endpoints=json.loads(Path(a.endpoints).read_text())['services'];s=kvp.Schema.load(Path(__file__).resolve().parents[1]/'interfaces/kvp.json');suite=ET.Element('testsuite',name='F1-D5-public');failures=0
 def run(name,fn):
  nonlocal failures
  case=ET.SubElement(suite,'testcase',classname='public',name=name);start=time.monotonic()
  try:fn()
  except Exception as e:failures+=1;ET.SubElement(case,'failure',message=str(e)).text=repr(e)
  case.set('time',str(time.monotonic()-start))
 def hello():
  with kvp.connect(s,endpoints['kv'][0]) as c:assert c.ping().ok
 def table():
  with urllib.request.urlopen('http://'+endpoints['control'][0]+'/admin/v1/shards',timeout=5) as r:t=json.load(r)
  assert len(t['shards'])>=4
  assert all(len(set(x['replicas']))==3 for x in t['shards'])
 run('hello_ping',hello);run('initial_shards',table)
 suite.set('tests','2');suite.set('failures',str(failures));out=Path(a.out);out.mkdir(parents=True,exist_ok=True);ET.ElementTree(suite).write(out/'junit.xml',encoding='utf-8',xml_declaration=True)
 sys.exit(1 if failures else 0)
if __name__=='__main__':main()
