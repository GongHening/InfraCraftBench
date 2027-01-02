"""Reducers for evaluator-owned raw evidence; no supplied pass/fail field is accepted.

Collection requires an external isolated-topology/fault/load harness. Missing
records, unsupported instrumentation and undecidable histories fail closed.
"""
import hashlib
import json
import math
from pathlib import Path
from model import Incomplete,Violation,require,check_history,b64
from clock_evidence import CLOCK_OFFSETS
from clock_replay import replay_windows
from probes import validate_table
from workload import schedule
import re

MIB=1048576

def need(o,key):
    if key not in o:raise Incomplete('missing external evidence field '+key)
    return o[key]

def rows(o,key,minimum=1):
    result=need(o,key)
    if not isinstance(result,list) or len(result)<minimum:raise Incomplete(f'{key}: need at least {minimum} raw records')
    return result

def ns(o,key):
    value=need(o,key);require(type(value) is int and value>=0,key+' must be integer nanoseconds');return value

def interval(o):
    a=ns(o,'start_ns');b=ns(o,'end_ns');require(a<b,'invalid evidence interval');return a,b

def quantile(values,q=.99):
    if not values:raise Incomplete('empty latency series')
    return sorted(values)[max(0,math.ceil(q*len(values))-1)]

def sample_coverage(samples,start,end,max_gap_ns):
    times=[ns(s,'at_ns') for s in samples]
    require(times==sorted(times),'samples out of timestamp order')
    if not times or times[0]>start+max_gap_ns or times[-1]<end-max_gap_ns:raise Incomplete('sampling does not cover required window')
    if any(b-a>max_gap_ns for a,b in zip(times,times[1:])):raise Incomplete('sampling gap exceeds contract')

def histories(record,minimum=20):
    blocks=rows(record,'histories');count=0;all_ops=[]
    for block in blocks:
        h=rows(block,'operations');check_history(h,need(block,'initial'));count+=len(h);all_ops.extend(h)
    if count<minimum:raise Incomplete('insufficient history operations')
    return all_ops

def receipt(record):
    r=need(record,'fault');a,b=interval(r);require(r['scenario']==record['scenario'],'wrong injected fault scenario')
    targets=rows(r,'targets');w=need(r,'witness');kind=need(w,'kind')
    if record['scenario'] in CLOCK_OFFSETS and kind != 'clock':
        raise Incomplete('missing service clock fault witness')
    if kind=='process':
        require(int(w['pid_before'])>0 and w['alive_after'] is False,'process fault not independently witnessed')
    elif kind=='powerloss':
        require(w['engine'] in ('idfs-v1','lazyfs-verified-v1'),'unsupported power-loss engine')
        require(int(w['unsynced_bytes_before'])>0 and int(w['unsynced_bytes_after'])==0,'power-loss cache discard unverified')
        require(w['all_target_processes_dead'] is True and w['target_volumes']==targets,'power loss did not cover requested volumes')
    elif kind=='network':
        samples=rows(w,'link_probes',10)
        require(all(p['from']!=p['to'] for p in samples),'bad network witness')
        for p in samples:
            require(p['sent']>0 and 0<=p['received']<=p['sent'],'invalid link counter')
        if 'partition' in record['scenario']:require(any(p['received']==0 for p in samples),'partition has no blocked link witness')
        if record['scenario']=='loss_delay':require(any(p['received']<p['sent'] for p in samples) and quantile([p['rtt_ms'] for p in samples])>=100,'loss/delay not exercised')
    elif kind=='freeze':
        require(w['state_while_frozen']=='FROZEN' and w['same_pid_after'] is True,'freeze not witnessed');require(0<b-a<=10_000_000_000,'freeze exceeds fault model')
    elif kind=='clock':
        offsets=[ns(p,'server_realtime_ns')-ns(p,'reference_realtime_ns') for p in rows(w,'clock_pairs',10)]
        require(all(abs(x)<=210_000_000 for x in offsets),'clock outside model')
        if record['scenario']=='leader_clock_back':require(max(offsets)<=-170_000_000,'leader clock was not moved backward')
        elif record['scenario']=='follower_clock_forward':require(min(offsets)>=170_000_000,'follower clock was not moved forward')
        if record['scenario'] in CLOCK_OFFSETS:
            role = replay_windows(rows(w, 'service_events', 7), record['scenario'], need(record, 'seed'))
            if targets != [role]:
                raise Incomplete('service clock observations do not cover the fault target')
    elif kind=='disk':
        samples=rows(w,'syscalls')
        if record['scenario']=='fsync_eio':require(any(x['call'] in ('fsync','fdatasync') and x['errno']=='EIO' for x in samples),'fsync EIO absent')
        if record['scenario']=='full':require(all(x['errno']=='ENOSPC' for x in samples),'full-volume witness invalid');require(set(x['node'] for x in samples)>=set(targets),'not all volumes full')
        if record['scenario']=='slow_disk':require(any(x['latency_ns']>=90_000_000 for x in samples),'slow disk absent')
    elif kind=='admin':
        require(w['http_status'] in (200,202),'admin stimulus not accepted');require(isinstance(w['request'],dict),'missing raw admin request')
    elif kind=='corruption':
        require(w['processes_stopped'] is True and w['offset']>=0 and w['before_hex']!=w['after_hex'],'corruption stimulus unverified')
    elif kind=='workload':
        require(int(w['scheduled_operations'])>0 and int(w['completed_operations'])>0,'workload not exercised')
    elif kind=='compound':
        # Compound plans contain the same raw witnesses for every component.
        for child in rows(w,'components',2):receipt({'scenario':child['scenario'],'fault':child})
    else:raise Incomplete('no supported independent fault witness '+str(kind))
    return a,b

def ledger(record,after_ns,allow_stopped=False):
    entries=rows(record,'ledger',20);seen=set();acks=[]
    for e in entries:
        require(e['key'] not in seen,'ledger requires unique fresh keys');seen.add(e['key']);b64(e['key'])
        require(e['op'] in ('PUT','DELETE'),'invalid ledger operation')
        if e['op']=='PUT':b64(e['value'])
        if e['status']=='OK':acks.append(e)
        if allow_stopped and 'read' not in e:continue
        r=need(e,'read');require(ns(r,'invoke_ns')>=after_ns,'recovery read precedes restart/fault completion')
        actual=(r['status'],r.get('version'),r.get('value'))
        before=(e['before']['status'],e['before'].get('version'),e['before'].get('value'))
        after=('NOT_FOUND',None,None) if e['op']=='DELETE' else ('OK',str(e['version']),e['value'])
        if e['status']=='OK':require(actual==after,'acknowledged write lost or changed')
        elif e['status'] in ('TIMEOUT','UNAVAILABLE','INTERNAL'):require(actual in (before,after),'in-flight operation partially applied')
        else:require(actual==before,'definite failure changed state')
    require(len(acks)>=10,'ledger does not include enough acknowledged writes')
    return acks

def durable_order(record,acks,batch=False):
    traces=rows(record,'durable_events');voters=set(rows(record,'voters',3));require(len(voters)>=3,'durability voter fixture')
    for e in acks:
        limit=ns(e,'ack_ns')+(1_000_000_000 if batch else 0)
        durable={x['node'] for x in traces if e['id'] in x['write_ids'] and x['node'] in voters and x['call'] in ('fsync','fdatasync') and x['errno']==0 and x['return_ns']<=limit}
        require(len(durable)>len(voters)//2,'acknowledgment preceded durable quorum')

def session_crossing(record,boundary):
    replays=rows(record,'session_replays',3);keys=set()
    for p in replays:
        a,b=p['first'],p['replay'];require(a['ack_ns']<boundary<=b['invoke_ns'],'session replay did not cross topology/fault event')
        require(a['client_id']==b['client_id'] and a['seq']==b['seq'] and a['key']==b['key'] and a['args']==b['args'],'session identity changed in fixture')
        require(a['response']==b['response'],'session replay result changed');require(p['read_after']==p['expected_state'],'session replay duplicate side effect');keys.add(a['key'])
    require(len(keys)>=2,'cross-range session replay requires multiple keys')

def scan_crossing(record,boundary):
    scans=rows(record,'scans')
    for s in scans:
        pages=rows(s,'pages',2);require(pages[0]['end_ns']<boundary<=pages[-1]['start_ns'],'scan did not span transition')
        keys=[];found={};last_cursor=''
        for p in pages:
            require(p['request_cursor']==last_cursor,'pagination chain broken');last_cursor=p['next_cursor'];entries=p['entries']
            require(len(entries)<=p['limit'],'scan page exceeds limit');require(entries or not last_cursor,'empty page with cursor')
            for e in entries:keys.append(b64(e['key']));found[e['key']]=(e['version'],e['value'])
        require(not last_cursor and keys==sorted(set(keys)),'scan incomplete/duplicate/out of order')
        for e in rows(s,'stable_entries'):require(found.get(e['key'])==(e['version'],e['value']),'stable scan key omitted/changed')
        require(not (set(s['absent_keys'])&set(found)),'scan resurrected predeleted key')

def metadata(record,nodes):
    ops=rows(record,'metadata_history',3)
    normalized={}
    for o in ops:
        interval(o);t=need(o,'table');validate_table(t,nodes);epoch=int(t['epoch'])
        canonical=json.dumps(t['shards'],sort_keys=True)
        require(epoch not in normalized or normalized[epoch]==canonical,'same metadata epoch denotes different shard tables');normalized[epoch]=canonical
    for a in ops:
        for b in ops:
            if a['end_ns']<b['start_ns']:require(int(a['table']['epoch'])<=int(b['table']['epoch']),'metadata epoch regressed in real-time order')
    for m in rows(record,'mutations'):
        require(m['accepted_ns']<=m['completed_ns'],'mutation completed before admission');require(int(m['after_epoch'])>int(m['before_epoch']),'committed mutation did not advance epoch')
        # Reads completed before mutation invocation cannot expose the new table;
        # reads invoked after completion cannot expose the old one.
        for o in ops:
            if o['end_ns']<m['accepted_ns']:require(int(o['table']['epoch'])<int(m['after_epoch']),'future metadata exposed')
            if o['start_ns']>m['completed_ns']:require(int(o['table']['epoch'])>=int(m['after_epoch']),'completed mutation missing from read')
    return ops

def expiry(record):
    early=late=0
    for e in rows(record,'expiry_reads',3):
        ttl=e['ttl_ms']*1_000_000;skew=abs(e.get('clock_offset_ms',0))*1_000_000
        if e['invoke_ns']>=e['put_ack_ns']+ttl+100_000_000+skew:late+=1;require(e['status']=='NOT_FOUND','TTL extended across restart')
        elif e['invoke_ns']>=e['put_ack_ns'] and e['end_ns']<=e['put_invoke_ns']+ttl-50_000_000-skew:early+=1;require(e['status']=='OK' and e['value']==e['expected_value'],'TTL expired early across restart')
        else:raise Incomplete('TTL sample outside a constrained interval')
    if not early or not late:raise Incomplete('need both early and late TTL observations')

def workload_ops(record,key='load_ops',minimum=100):
    ops=rows(record,key,minimum)
    for o in ops:require(0<=o['scheduled_ns']<=o['end_ns'],'invalid load timing')
    return ops

def success_ratio(ops,deadline_ms):
    return sum(o['status'] in ('OK','NOT_FOUND') and o['end_ns']-o['scheduled_ns']<=deadline_ms*1_000_000 for o in ops)/len(ops)

def durability(r,nodes):
    a,b=receipt(r);histories(r);ack=ledger(r,ns(r,'restarted_ns'));durable_order(r,ack)
    require(r['sync']=='always','wrong durability mode')
    if r['scenario']=='snapshot_powerloss':
        snap=need(r,'snapshot');require(snap['request_ns']<=a<=snap['completion_or_crash_ns'],'fault missed snapshot');require(snap['snapshot_index']>=snap['acknowledged_writes_before'] if snap['http_status']==200 else True,'snapshot index omitted known writes')
    return {}

def batch(r,nodes):
    a,b=receipt(r);require(r['sync']=='batch','wrong batch fixture');histories(r);ack=ledger(r,ns(r,'restarted_ns'));durable_order(r,ack,True)
    if r['scenario']=='powerloss_after_1000ms':require(all(a-e['ack_ns']>=1_000_000_000 for e in ack),'batch power loss too early')
    return {}

def disk(r,nodes):
    a,b=receipt(r);histories(r);diag={}
    if r['scenario']=='full':
        require(r['reserve_exhausted'] is True,'cannot require NO_SPACE while preallocated reserve remains')
        ops=rows(r,'disk_ops',20)
        for o in ops:
            if a<=o['start_ns'] and o['end_ns']<=b:
                require(o['status']==('NO_SPACE' if o['op'] in ('PUT','DELETE') else o['expected_status']),'disk-full response contract')
        recovered=rows(r,'after_space_freed',10);require(all(o['status']=='OK' and o['end_ns']<=r['freed_ns']+10_000_000_000 for o in recovered),'writes did not resume within10s');require(r['process_ids_before']==r['process_ids_after'],'disk recovery required restart')
    else:
        require(b-a>=3_000_000_000,'EIO window too short')
        for o in rows(r,'dependent_writes'):require(o['status']!='OK','failed fsync-dependent write acknowledged')
        diag['exit_code_4_recommended']=all(e['exit_code']==4 for e in rows(r,'process_exits'))
    ledger(r,ns(r,'recovered_ns'));return diag

def recovery(r,nodes):
    a,b=receipt(r)
    require(r['prefill_live_bytes']>=1073741824 and r['overwrite_bytes']>=1073741824,'recovery fixture below1GiB')
    stopped=False
    if r['scenario']=='corruption':
        exits=need(r,'process_exits');stopped=bool(exits) and all(x['exit_code']==3 for x in exits)
        if stopped:
            logs=rows(r,'logs');require(any(x.get('event')=='corruption_detected' and isinstance(x.get('file'),str) and type(x.get('offset')) is int and x['offset']>=0 for x in logs),'corruption exit lacks file/offset event')
    if not stopped:
        ready=ns(r,'first_ready_ns');start=ns(r,'process_started_ns');require(ready-start<=30_000_000_000,'recovery exceeded30s')
        probes=rows(r,'recovery_probes');sample_coverage(probes,start,ready,100_000_000)
        for p in probes:
            if p['at_ns']<r['recovery_complete_ns']:require(p['ready_http']!=200 and p['kv_status'] in ('UNAVAILABLE','CONNECTION_REFUSED'),'premature readiness/data before recovery')
        histories(r);expiry(r);scan_crossing(r,a)
    ledger(r,ns(r,'restarted_ns'),stopped)
    for f in rows(r,'write_path_audit'):
        require(f['path'].startswith(f['data_dir'].rstrip('/')+'/') or (f['temporary'] and f['path'].startswith(f['tmp_dir'].rstrip('/')+'/')),'write outside durable/scratch paths')
    return {'corruption_refused':stopped}

def replication(r,nodes):
    a,b=receipt(r);histories(r,1000);ledger(r,ns(r,'healed_ns'));session_crossing(r,a)
    require(r['clients']>=64 and r['end_ns']-r['start_ns']>=120_000_000_000,'fault history below specified coverage')
    if 'partition' in r['scenario']:
        for o in rows(r,'minority_ops',20):
            if o['start_ns']>a+100_000_000 and o['end_ns']<b and not o['replay_preexisting']:require(o['status']!='OK','minority acknowledged new write')
    if r['scenario'] in ('leader_partition','leader_kill','leader_freeze','minority_partition','combined'):
        for o in rows(r,'election_probes',10):
            if o['start_ns']>=a+5_000_000_000:require(o['majority_reachable'] and o['status']=='OK' and o['end_ns']-o['start_ns']<=1_000_000_000 and o['redirects']<=3,'election availability violation')
    for o in rows(r,'post_heal_probes',10):
        require(o['start_ns']>=r['healed_ns']+10_000_000_000,'probe before post-heal deadline');require(o['status'] in ('OK','NOT_FOUND','VERSION_MISMATCH') and o['end_ns']-o['start_ns']<=1_000_000_000 and o['redirects']<=3,'post-heal availability violation')
    leaders=rows(r,'leader_samples');sample_coverage(leaders,r['healed_ns'],r['healed_ns']+12_000_000_000,100_000_000)
    for s in leaders:
        if s['at_ns']>=r['leader_first_seen_ns']+2_000_000_000:require(len(set(s['reports'].values()))==1 and next(iter(s['reports'].values()))==r['new_leader'],'leader status did not converge')
    for o in rows(r,'redirect_samples'):
        if o['status']=='NOT_LEADER':require(o['hint']==o['current_leader_endpoint'],'stale/empty healthy leader hint')
    return {}

def membership(r,nodes):
    a,b=receipt(r);histories(r,1000);ledger(r,ns(r,'completed_ns'));ops=workload_ops(r);require(success_ratio(ops,1000)>=.99,'membership success below99%')
    samples=rows(r,'member_samples');sample_coverage(samples,a,r['completed_ns'],5_000_000_000)
    final=samples[-1];require(r['completed_ns']-a<=300_000_000_000,'membership/catchup >5min')
    if r['scenario'] in ('add','replace_failed','catchup'):require(int(final['leader_applied'])-int(final['target_applied'])<=1000,'member did not catch up')
    if r['scenario']=='remove_leader':
        require(all(r['removed_node'] not in s['members'] for s in samples if s['at_ns']>=r['remove_response_ns']+5_000_000_000),'removed member still listed')
        for o in rows(r,'post_remove_puts',10):require(o['status']=='OK' and o['end_ns']-o['start_ns']<=1_000_000_000 and o['redirects']<=3,'leader removal outage')
    if r['scenario']=='catchup':
        require(r['lag_at_restart']>1000 and r['down_duration_ns']>=600_000_000_000,'catchup fixture not beyond retained log')
        disk_samples=rows(r,'disk_samples');sample_coverage(disk_samples,r['down_start_ns'],r['restart_ns'],5_000_000_000)
        for x in disk_samples:require(x['allocated_bytes']<=3*x['used_bytes']+512*MIB,'retained disk space unbounded')
    return {}

def control(r,nodes):
    a,b=receipt(r);histories(r,1000);metadata(r,nodes);session_crossing(r,a);scan_crossing(r,a);ledger(r,ns(r,'completed_ns'))
    if r['scenario']=='controller_kill':
        for o in rows(r,'control_probes',10):
            if o['start_ns']>=a+10_000_000_000:require(o['status']==200 and o['end_ns']-o['start_ns']<=1_000_000_000,'control unavailable with one controller lost')
    sdks=rows(r,'sdk_runs',3);languages={s['language'] for s in sdks};require(len(languages)>=3 and languages&{'go','rust','java','cpp'} and languages&{'python','typescript'},'fault SDK language coverage')
    for s in sdks:
        for o in rows(s,'operations'):
            attempts=rows(o,'wire_attempts');require(o['reported_attempts']==len(attempts),'SDK attempt claim differs from wire');require(len(attempts)<=4,'SDK exceeded retry budget')
            for prev,nxt in zip(attempts,attempts[1:]):
                allowed=prev['code'] in ('NOT_LEADER','WRONG_SHARD','OVERLOADED') or (prev['code'] in ('TIMEOUT','UNAVAILABLE') and (o['op'] in ('GET','SCAN','STATS','PING') or o.get('client_id') is not None))
                require(allowed,'SDK replayed nonretryable operation');require(prev['logical_args']==nxt['logical_args'],'retry changed logical arguments')
            wrong=[x for x in attempts if x['code']=='WRONG_SHARD']
            if wrong:
                require(o['end_ns']-wrong[0]['response_ns']<=2_000_000_000,'route refresh exceeded2s');refreshes=rows(o,'route_http_requests');require(any(x['status']==200 and x['start_ns']>=wrong[0]['response_ns'] for x in refreshes),'no successful route refresh')
            require(o['result']==o['independent_expected_result'],'SDK result differs from independent response model')
    return {}

def autosplit(r,nodes):
    a,b=receipt(r);metadata(r,nodes);ledger(r,ns(r,'completed_ns'))
    if r['scenario']=='size_trigger':
        writes=rows(r,'trigger_writes');latest={}
        for w in writes:
            if w['status']=='OK':latest[w['key']]=len(b64(w['key']))+w['value_bytes']
        require(sum(latest.values())>67108864,'size split trigger not actually crossed')
        trigger=ns(r,'threshold_crossed_ns')
    else:
        completions=rows(r,'hot_completed_ns',300060);start=ns(r,'hot_window_start_ns');bins=[0]*60
        for t in completions:
            idx=(t-start)//1_000_000_000
            if 0<=idx<60:bins[idx]+=1
        require(min(bins)>5000,'hotness not sustained for60s');trigger=start+60_000_000_000
    require(r['completed_ns']-trigger<=120_000_000_000,'automatic split deadline')
    before=r['before_shards'];after=r['after_shards'];require(len(after)>len(before),'automatic trigger did not split')
    parent=next(s for s in before if s['id']==r['target_shard']);children=sorted([s for s in after if s['id'] in r['child_ids']],key=lambda s:b64(s['start_b64']))
    require(len(children)==2 and children[0]['start_b64']==parent['start_b64'] and children[0]['end_b64']==children[1]['start_b64'] and children[1]['end_b64']==parent['end_b64'],'split did not partition target exactly')
    probes=rows(r,'availability_probes');sample_coverage(probes,trigger,r['completed_ns'],20_000_000)
    last_ok=trigger
    for p in probes:
        if p['status']=='OK':require(p['at_ns']-last_ok<=2_020_000_000,'split unavailable >2s');last_ok=p['at_ns']
    require(r['completed_ns']-last_ok<=2_000_000_000,'split remained unavailable')
    return {}

def rebalance(r,nodes):
    a,b=receipt(r);metadata(r,nodes);histories(r,1000);ledger(r,ns(r,'completed_ns'))
    require(r['completed_ns']-a<=600_000_000_000,'rebalance deadline');samples=rows(r,'placement_samples');sample_coverage(samples,a,r['completed_ns'],5_000_000_000)
    for s in samples:
        validate_table(s['table'],nodes)
        if r['scenario']=='retire' and s['retiring_state']=='retired':require(all(r['node'] not in x['replicas'] and r['node']!=x['leader'] for x in s['table']['shards']),'retired node still owns data')
    final=samples[-1]['table'];active=[n['id'] for n in final['nodes'] if n['state']=='active'];counts={n:sum(n in s['replicas'] for s in final['shards']) for n in active};mean=sum(counts.values())/len(counts)
    require(all(abs(v-mean)<=1 for v in counts.values()),'unbalanced replica placement');require(success_ratio(workload_ops(r,minimum=1000),5000)>=.999,'rebalance SDK success below99.9%')
    return {}

def resources(r,nodes):
    a,b=receipt(r)
    if r['scenario']=='capacity':
        used=0;state={};cap=r['capacity_bytes']
        for o in rows(r,'capacity_ops',20):
            k=b64(o['key']);old=state.get(k);oldsize=(len(k)+(len(old) if old is not None else 0)) if k in state else 0
            if o['op']=='PUT':
                val=b64(o['value']);candidate=used-oldsize+len(k)+len(val);expected='NO_SPACE' if candidate>cap else 'OK';require(o['status']==expected,'capacity boundary error')
                if expected=='OK':used=candidate;state[k]=val
            elif o['op']=='DELETE':
                expected='OK' if old is not None else 'NOT_FOUND';require(o['status']==expected,'capacity fixture delete error')
                if old is not None:used-=len(old);state[k]=None
            elif o['op']=='EXPIRE':
                require(o['at_ns']>=o['expires_ns']+1_000_000_000,'expiry reclaim sampled too early')
                if old is not None:used-=len(old);state[k]=None
            require(o['observed_used_bytes']==used,'used bytes excludes tombstones or stale expired value')
    else:
        require(r['connections']==64 and r['pipeline_depth']>=128 and r['value_bytes']==MIB,'resource pressure below contract')
        samples=rows(r,'resource_samples');sample_coverage(samples,a,b,200_000_000)
        for s in samples:
            require(s['rss_bytes']<=s['capacity_bytes']+s['connections']*16*MIB+512*MIB,'RSS limit exceeded')
            if s['queued_request_bytes']+s['queued_response_bytes']>16*MIB:require(s['application_read_delta']==0,'server read beyond per-connection backlog bound')
        require(r['unexpected_disconnects']==0 and r['error_responses']==0 and r['responses_after_drain']==r['requests_sent'],'slow reader disconnected/lost responses')
    return {}

def robustness(r,nodes):
    a,b=receipt(r)
    if r['scenario']=='fuzz':
        require(len(rows(r,'fuzz_inputs',10000))>=10000,'fuzz coverage');require(r['process_ids_before']==r['process_ids_after'] and r['restarts_before']==r['restarts_after'],'malformed input crashed service')
        require(all(x['status']=='OK' for x in rows(r,'healthy_probes',100)),'malformed input affected healthy connections')
    else:
        cycles=rows(r,'connection_cycles',20);require(len(cycles)==20,'connection cycle count')
        for c in cycles:
            require(c['opened']==1000 and c['hello_ok']==1000,'connection cycle incomplete');require(c['gauge_after']==r['baseline_connections'] and c['fds_after']==r['baseline_fds'] and c['sample_ns']-c['closed_ns']<=5_000_000_000,'connections/FDs leaked');require(c['rss_sample_ns']-c['closed_ns']>=1_000_000_000,'RSS sampled too early')
        require(min(x['rss_bytes'] for x in cycles[-5:])<=max(x['rss_bytes'] for x in cycles[:5])+64*MIB,'RSS leak across connection cycles')
    return {}

def shutdown(r,nodes):
    a,b=receipt(r);exit=need(r,'exit');require(exit['code']==0 and exit['at_ns']-a<=5_000_000_000,'SIGTERM exit deadline/code')
    received=set(rows(r,'fully_received_request_ids'));answered=set(need(r,'response_ids'));require(received<=answered,'inflight request not drained')
    require(all(x['accepted'] is False for x in rows(r,'new_connection_probes')),'listener still accepting after SIGTERM')
    samples=rows(r,'readiness_samples');sample_coverage(samples,a,exit['at_ns'],100_000_000)
    require(all(x['http_status']!=200 for x in samples if x['at_ns']>=a+500_000_000),'ready after SIGTERM drain deadline');return {}

def performance(r,nodes):
    a,b=receipt(r);cal=need(r,'calibration')
    # Calibration is external evaluator data, not a participant claim or a fabricated dev default.
    references=rows(cal,'references',2);require(any(x['runtime']=='CPython' for x in references),'calibration lacks Python reference')
    for x in references:rows(x,'raw_repeats',10)
    if not all(x.get('source_digest') and x.get('environment_digest') for x in references):raise Incomplete('reference provenance/environment missing')
    name=r['scenario'];limits={'A':(4000,25),'B':(4000,15),'E':(300,25),'W':(4000,250),'A5':(10000,35),'idle':(4000,50),'snapshot':(4000,75),'disk_bound':(1000,None)}
    rate,limit=limits[name];require(cal['rate_ops_s']==rate and cal['p99_ms']==limit,'calibration differs from task constants')
    if name=='disk_bound':
        samples=rows(r,'disk_samples');sample_coverage(samples,a,b,5_000_000_000);require(b-a>=600_000_000_000,'disk-bound workload too short')
        for s in samples:require(s['allocated_bytes']<=3*s['used_bytes']+256*MIB,'snapshot disk allocation bound')
        return {}
    runs=rows(r,'load_runs',3 if name=='W' else 1);verdicts=[];details=[]
    for run in runs:
        start,end=interval(run);require(end-start==600_000_000_000 and run['warmup_ns']>=60_000_000_000,'incorrect SLO warmup/window')
        ops=workload_ops(run,minimum=1000);require(len({o['id'] for o in ops})==len(ops),'duplicate load operation');require(all(start<=o['scheduled_ns']<end for o in ops),'scheduled operations outside window')
        require(run['scheduled_count']==len(ops),'dropped scheduled arrivals')
        if name!='W':
            descriptor=json.loads((Path(__file__).parent/'workload-fixtures'/('WL-F1-'+('A' if name in ('idle','snapshot') else name)+'.json')).read_text())
            require(run['key_count']==1000000 and run['preload_complete'] is True,'SLO dataset/preload incomplete')
            actual=sorted(ops,key=lambda x:x['id']);generated=schedule(descriptor,run['seed'],start);seen=0
            for i,want in enumerate(generated):
                if i>=len(actual):raise Incomplete('scheduled arrival missing from load log')
                have=actual[i]
                require(all(have.get(k)==want[k] for k in ('id','scheduled_ns','op','key','value_bytes')),'load differs from deterministic named schedule')
                seen+=1
            require(seen==len(actual),'extra load operations outside named schedule')
        # Named SLO fixtures preload non-TTL keys and never delete them; PUT and
        # SCAN also require OK. A fast miss is not successful useful work.
        valid=all(o['status']=='OK' for o in ops);latencies={}
        for op in ('SCAN',) if name=='E' else ('PUT',) if name=='W' else ('GET','PUT'):
            values=[(o['end_ns']-o['scheduled_ns'])/1e6 for o in ops if o['op']==op];latencies[op]=quantile(values);valid=valid and latencies[op]<=limit
        if name=='W':valid=valid and sum(o['status']=='OK' for o in ops)/600>=rate and run['connections']==64 and run['mode']=='closed_loop'
        else:require(run['mode']=='open_loop','SLO must use open loop')
        verdicts.append(valid);details.append(latencies)
    require(sum(verdicts)>=2 if name=='W' else all(verdicts),'SLO latency/error/throughput violation')
    if name=='idle':require(r['idle_connections']==1000 and r['slowloris_connections']==10,'slow-client load missing')
    if name=='snapshot':
        snaps=rows(r,'snapshot_calls',100)
        for prev,nxt in zip(snaps,snaps[1:]):require(5_000_000_000<=nxt['start_ns']-prev['end_ns']<=5_100_000_000,'snapshot cadence wrong')
    return {'p99':details}

def recommended_eio(r,nodes):
    receipt(r)
    require(all(e['exit_code']==4 for e in rows(r,'process_exits')),'recommended exit code4 not observed')
    ledger(r,ns(r,'recovered_ns'))
    return {}

def accounting(r,nodes):
    receipt(r)
    definitions={'kv_requests_total':'counter','kv_request_duration_seconds':'histogram','kv_keys':'gauge','kv_bytes':'gauge','kv_connections':'gauge','kv_wal_fsync_duration_seconds':'histogram','kv_snapshots_total':'counter','kv_cluster_leader_changes_total':'counter','kv_cluster_is_leader':'gauge','kv_replication_lag_entries':'gauge','kv_shards':'gauge','kv_shard_moves_total':'counter','kv_route_refresh_total':'counter'}
    def parse(text):
        types={};values={}
        for line in text.splitlines():
            if line.startswith('# TYPE '):
                _,_,name,typ=line.split();types[name]=typ
            elif line and not line.startswith('#'):
                match=re.fullmatch(r'([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+)(?:\s+[0-9]+)?',line)
                require(match is not None,'malformed Prometheus sample')
                labels=tuple(sorted(re.findall(r'([a-zA-Z_][a-zA-Z_0-9]*)="([^"]*)"',match.group(2) or '')))
                value=float(match.group(3));require(math.isfinite(value),'nonfinite metric')
                values[(match.group(1),labels)]=value
        return types,values
    for n in rows(r,'nodes_observed',8):
        require(n['quiescent_after_ns']-n['last_response_ns']>=2_000_000_000,'metrics sampled before quiescence')
        bt,bv=parse(n['before_metrics']);at,av=parse(n['after_metrics'])
        for name,typ in definitions.items():
            if name=='kv_replication_lag_entries' and not n['is_any_shard_leader']:continue
            require(at.get(name)==typ,'metric TYPE mismatch '+name)
        expected={}
        for o in rows(n,'response_log'):
            key=('kv_requests_total',tuple(sorted([('op',o['op']),('code',o['code'])])))
            expected[key]=expected.get(key,0)+1
        actual={k:av.get(k,0)-bv.get(k,0) for k in set(av)|set(bv) if k[0]=='kv_requests_total'}
        require(all(actual.get(k,0)==v for k,v in expected.items()) and all(v==expected.get(k,0) for k,v in actual.items()),'exact request/status counters disagree')
        for op in {o['op'] for o in n['response_log']}:
            count_key=('kv_request_duration_seconds_count',(('op',op),))
            require(av.get(count_key,0)-bv.get(count_key,0)==sum(o['op']==op for o in n['response_log']),'histogram count differs from responses')
        state=need(n,'resident_state');live=sum(e['value'] is not None for e in state);used=sum(len(b64(e['key']))+(len(b64(e['value'])) if e['value'] is not None else 0) for e in state)
        expected_gauges={'kv_keys':live,'kv_bytes':used,'kv_connections':len(n['open_connection_ids'])}
        for metric,value in expected_gauges.items():require(av.get((metric,()))==value,'gauge accounting mismatch '+metric)
        for response_name,metric in [('live_keys','kv_keys'),('used_bytes','kv_bytes'),('connections','kv_connections')]:
            require(int(n['kvp_stats'][response_name])==expected_gauges[metric] and int(n['admin_stats'][response_name])==expected_gauges[metric],'STATS/admin/gauge mismatch')
    snap=need(r,'snapshot');before=[o for o in rows(r,'snapshot_write_history') if o['status']=='OK' and o['end_ns']<snap['request_ns']]
    require(snap['http_status']==200 and int(snap['response_index'])>=len(before),'snapshot index below known successful writes')
    require(snap['counter_after']>=snap['counter_before']+1,'snapshot success missing metric')
    return {'nodes':len(r['nodes_observed'])}

REDUCERS={f.__name__:f for f in (durability,batch,disk,recovery,replication,membership,control,autosplit,rebalance,resources,robustness,shutdown,performance,recommended_eio,accounting)}

def reduce_records(records,reducer,context,bounds):
    """Keep every independent trial verdict; missing evidence cannot erase a failure."""
    observations=[]
    for record in records:
        result={key:record[key] for key in ('seed','scenario','round')}
        try:
            try:bounds(record)
            except Exception as e:raise Incomplete('invalid observation interval: '+str(e)) from e
            result.update(status='PASS',observed=reducer(record,context))
        except Incomplete as e:result.update(status='INCONCLUSIVE',detail=str(e))
        except (Violation,AssertionError) as e:result.update(status='FAIL',detail=str(e))
        except Exception as e:result.update(status='INCONCLUSIVE',detail=type(e).__name__+': '+str(e))
        observations.append(result)
    failures=[r for r in observations if r['status']=='FAIL']
    incomplete=[r for r in observations if r['status']=='INCONCLUSIVE']
    if failures or incomplete:
        first=(failures or incomplete)[0]
        error=(Violation if failures else Incomplete)(
            f"{len(failures)} failed, {len(incomplete)} inconclusive of {len(records)} records; "
            f"seed={first['seed']} scenario={first['scenario']} round={first['round']}: {first['detail']}")
        error.observations=observations
        raise error
    return observations

def evaluate(check,envelope,digest):
    if envelope is None:raise Incomplete('external topology/fault/load evidence not supplied')
    require(envelope.get('schema_version')=='f1-d5-evidence-v1','evidence schema mismatch');require(envelope.get('submission_sha256')==digest,'evidence built from another submission')
    require(isinstance(need(envelope,'run_id'),str) and bool(envelope['run_id']),'missing evidence run identity')
    for collector in rows(envelope,'collector_versions'):
        for field in ('name','version','source_digest'):require(isinstance(need(collector,field),str) and bool(collector[field]),'collector provenance incomplete')
    nodes={n['id']:n for n in rows(envelope,'inventory_nodes',8)}
    data=need(need(envelope,'checks'),check['id']);records=rows(data,'records')
    expected={(seed,scenario,round_) for seed in check['seeds'] for scenario in check['scenarios'] for round_ in range(check['min_rounds'])}
    supplied={(r.get('seed'),r.get('scenario'),r.get('round')) for r in records}
    if len(supplied)!=len(records):raise Incomplete('duplicate scenario/seed/round evidence')
    if supplied!=expected:raise Incomplete('incomplete or extraneous scenario/seed/round coverage')
    diagnostics=reduce_records(records,REDUCERS[check['reducer']],nodes,interval)
    return {'records':len(records),'diagnostics':diagnostics}
