#!/usr/bin/env python3
"""Public HTTP/SSE smoke checks. Standard library only; no hidden inputs."""
import argparse
import json
import urllib.error
import urllib.request


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--endpoints',required=True)
    parser.add_argument('--model',default='sim-7b-v1')
    parser.add_argument('--api-key')
    args=parser.parse_args()
    endpoints=json.load(open(args.endpoints))['services']
    for address in endpoints['admin']:
        with urllib.request.urlopen('http://'+address+'/readyz',timeout=5) as response:
            assert response.status==200,'readiness failed'
    for address in endpoints['llm']:
        for streaming in (False,True):
            body={'model':args.model,'messages':[{'role':'user','content':'Hello 世界 🌍'}],
                  'temperature':0,'max_tokens':16,'stream':streaming}
            if streaming:
                body['stream_options']={'include_usage':True}
            headers={'Content-Type':'application/json'}
            if args.api_key:
                headers['Authorization']='Bearer '+args.api_key
            request=urllib.request.Request('http://'+address+'/v1/chat/completions',json.dumps(body).encode(),headers)
            with urllib.request.urlopen(request,timeout=120) as response:
                assert response.status==200
                if streaming:
                    events=[]
                    for line in response:
                        if line.startswith(b'data: '):
                            payload=line[6:].strip()
                            events.append('[DONE]' if payload==b'[DONE]' else json.loads(payload))
                    assert events and events[-1]=='[DONE]','truncated SSE'
                    assert events[0]['choices'][0]['delta']['role']=='assistant'
                    assert events[-2]['choices']==[] and events[-2]['usage']['completion_tokens']>0
                else:
                    doc=json.load(response)
                    assert doc['model']==args.model and doc['choices'][0]['message']['role']=='assistant'
                    assert doc['usage']['total_tokens']==doc['usage']['prompt_tokens']+doc['usage']['completion_tokens']
    print('public HTTP/SSE smoke checks passed; this is not a hidden score')


if __name__=='__main__':
    main()
