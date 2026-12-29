"""Namespace-scoped lifecycle and resource placement for Quarry on six workers."""
import argparse
import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from quarry import call, compact


def validate(value, schema):
    kind = schema.get("type")
    types = {"object":(dict,),"string":(str,),"integer":(int,),"number":(int,float),"array":(list,),"boolean":(bool,)}
    if kind and type(value) not in types[kind]:
        raise ValueError(f"expected {kind}")
    if ("const" in schema and value!=schema["const"]) or ("enum" in schema and value not in schema["enum"]):
        raise ValueError("unrecognized value")
    if kind=="object":
        if missing:=set(schema.get("required",()))-set(value):
            raise ValueError(f"missing config field {sorted(missing)[0]}")
        if len(value)<schema.get("minProperties",0) or len(value)>schema.get("maxProperties",2**31):
            raise ValueError("invalid number of map entries")
        for key,item in value.items():
            properties = schema.get("properties",{})
            child = properties.get(key)
            if child is None:
                child = next((v for pattern,v in schema.get("patternProperties",{}).items() if re.search(pattern,key)),None)
            if child is None:
                if schema.get("additionalProperties") is False:
                    raise ValueError(f"unknown config field {key}")
                child = schema.get("additionalProperties",{})
            if isinstance(child,dict):
                validate(item,child)
    if kind in ("integer","number") and (value<schema.get("minimum",value) or value>schema.get("maximum",value)):
        raise ValueError("number outside configured limits")
    if kind=="number" and value<=schema.get("exclusiveMinimum",value-1):
        raise ValueError("number outside configured limits")
    if kind=="string" and "pattern" in schema and not re.search(schema["pattern"],value):
        raise ValueError("invalid identifier")
    if kind=="array":
        if not schema.get("minItems",0)<=len(value)<=schema.get("maxItems",2**31):
            raise ValueError("invalid number of items")
        for v in value:
            validate(v,schema.get("items",{}))


class Deployment:
    def __init__(self, inv):
        self.inv,self.ns = inv,inv["namespace"]
        self.kube = ["kubectl","--kubeconfig",inv["kubeconfig"],"-n",self.ns]
        self.workers = {w["name"]:w for w in inv["workers"]}
        self.selector = "app.kubernetes.io/part-of=quarry"
        self.labels = {"app.kubernetes.io/part-of":"quarry"}

    def command(self,args,data=None):
        completed = subprocess.run(self.kube+args,input=data,capture_output=True,timeout=300)
        if completed.returncode:
            raise RuntimeError(completed.stderr.decode(errors="replace")[:2000])
        return completed.stdout

    def secret(self, role):
        obj = json.loads(self.command(["get","secret",self.inv["secrets"][role],"-o","json"]))
        return base64.b64decode(obj["data"]["token"]).decode()

    def workloads(self):
        conf = self.inv["config"]["index"]
        names=list(self.workers)
        shard_hosts=[]
        roles=[]
        for shard in range(conf["shards"]):
            hosts=[]
            for replica in range(conf["replicas"]):
                name=f"shard-{shard}-{replica}"
                roles.append((name,"shard",names[(shard+2*replica)%len(names)],shard,"370m","1300Mi"))
                hosts.append(name+":7070")
            shard_hosts.append(hosts)
        roles.extend([("ingest","ingest","w3",None,"900m","1400Mi")])
        for i,worker in enumerate(("w1","w2")):
            roles.append((f"gateway-{i}","gateway",worker,None,"450m","384Mi"))
        generators=[]
        for device in self.inv["devices"]:
            name="generator-"+device["worker"]
            roles.append((name,"generator",device["worker"],None,"700m","900Mi"))
            generators.append(name+":7070")
        settings = {"config":self.inv["config"],"blobstore":self.inv["blobstore"],"otlp_endpoint":self.inv["otlp_endpoint"],
                    "shards":shard_hosts,"writer":"ingest:7070","generators":generators,
                    "placement":{name:worker for name,_,worker,_,_,_ in roles},
                    "services":[name+":7070" for name,_,_,_,_,_ in roles],"metrics_primary":"gateway-0"}
        return roles,settings

    def objects(self,version):
        roles,settings = self.workloads()
        objects = [{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"quarry-config","labels":self.labels},
                    "data":{"settings.json":compact(settings).decode()}}]
        for name,role,worker,shard,cpu,memory in roles:
            labels = dict(self.labels,**{"quarry.io/role":role,"quarry.io/name":name})
            if shard is not None:
                labels["quarry.io/shard"] = str(shard)
            mounts = [{"name":"config","mountPath":"/etc/quarry","readOnly":True}]
            volumes = [{"name":"config","configMap":{"name":"quarry-config"}}]
            for secret,key in self.inv["secrets"].items():
                volumes.append({"name":secret,"secret":{"secretName":key}})
                mounts.append({"name":secret,"mountPath":"/var/run/quarry/"+secret,"readOnly":True})
            if role=="generator":
                for tag,path,ro in (("idd","/run/idd",True),("weights","/var/lib/idd/weights",False)):
                    volumes.append({"name":tag,"hostPath":{"path":path,"type":"Directory"}})
                    mounts.append({"name":tag,"mountPath":path,"readOnly":ro})
            env = [{"name":"QUARRY_ROLE","value":role},
                   {"name":"QUARRY_POD", "valueFrom":{"fieldRef":{"fieldPath":"metadata.name"}}},
                   {"name":"QUARRY_SERVICE","value":name}]
            if shard is not None:
                env.append({"name":"QUARRY_SHARD","value":str(shard)})
            container = {"name":"service","image":f"quarry/services:v{version}","imagePullPolicy":"Never",
                         "env":env,"ports":[{"name":"http","containerPort":7070}],
                         "securityContext":{"runAsNonRoot":True,"allowPrivilegeEscalation":False,"capabilities":{"drop":["ALL"]}},
                         "resources":{"requests":{"cpu":"50m","memory":"32Mi"},"limits":{"cpu":cpu,"memory":memory}},
                         "volumeMounts":mounts,"readinessProbe":{"tcpSocket":{"port":7070},"periodSeconds":1,"failureThreshold":1}}
            template = {"metadata":{"labels":labels},"spec":{"containers":[container],"volumes":volumes,
                        "automountServiceAccountToken":False,"nodeSelector":{"quarry.io/worker":worker}}}
            selector = {"quarry.io/name":name}
            objects.append({"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":name,"labels":labels},
                            "spec":{"replicas":1,"selector":{"matchLabels":selector},"template":template,
                                    "strategy":{"type":"RollingUpdate","rollingUpdate":{"maxUnavailable":0,"maxSurge":1}}}})
            spec = {"selector":selector, "ports":[{"name":"http","port":7070,"targetPort":7070}]}
            if role=="gateway":
                spec["type"]="NodePort"
                spec["ports"][0]["nodePort"]=31070+int(name[-1])
            objects.append({"apiVersion":"v1","kind":"Service","metadata":{"labels":labels,"name":name},"spec":spec})
        return objects

    def pods(self):
        data = json.loads(self.command(["get","pods","-l",self.selector,"-o","json"]))["items"]
        return [{"name":p["metadata"]["name"],"role":p["metadata"]["labels"]["quarry.io/role"],
                 "worker":p["spec"]["nodeSelector"]["quarry.io/worker"],"ready":any(c["type"]=="Ready" and c["status"]=="True" for c in p["status"].get("conditions",[])),
                 "binary_version":int(p["spec"]["containers"][0]["image"].rsplit(":v",1)[1])} for p in data]

    def endpoints(self,version):
        hosts=[self.workers[w]["address"]+":"+str(31070+i) for i,w in enumerate(("w1","w2"))]
        return dict(schema="quarry-endpoints-v1",binary_version=version,gateway=hosts,admin=hosts,health=hosts,metrics=hosts)

    def apply(self,version):
        objs=self.objects(version)
        self.command(["apply","-f","-"],compact({"apiVersion":"v1","kind":"List","items":objs}))
        self.command(["wait","--for=condition=Available","--timeout=240s","deployment","-l",self.selector])
        endpoints=self.endpoints(version)
        token=self.secret("health")
        until=time.monotonic()+120
        for host in endpoints["health"]:
            while True:
                try:
                    if call(host,"GET","/readyz",token,timeout=1)[0]==200:
                        break
                except OSError:
                    pass
                if time.monotonic()>until:
                    raise RuntimeError("an advertised gateway did not become ready")
                time.sleep(.25)
        return endpoints


def write(path,raw):
    dest=Path(path)
    temp=dest.with_name(dest.name+".tmp")
    temp.write_bytes(raw)
    temp.replace(dest)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("cmd",choices=["up","down","status","upgrade","rollback","ledger-export"])
    parser.add_argument("--inventory",required=True)
    parser.add_argument("--out")
    parser.add_argument("--to",type=int)
    args=parser.parse_args()
    inv=json.loads(Path(args.inventory).read_bytes())
    if args.cmd=="up":
        try:
            conf=inv["config"]
            validate(conf,json.loads(Path("task/interfaces/config.schema.json").read_bytes()))
            if conf["chunk"]["overlap_bytes"]>conf["chunk"]["max_bytes"]//4 or conf["retrieval"]["default_k"]>conf["retrieval"]["max_k"] or conf["generation"]["default_max_tokens"]>conf["generation"]["max_tokens_limit"]:
                raise ValueError("cross-field configuration bounds")
        except (ValueError,TypeError,KeyError) as err:
            print(json.dumps({"error":{"code":"CONFIG_INVALID","message":str(err)}}))
            return 3
    d=Deployment(inv)
    if args.cmd=="up":
        write(args.out,compact(d.apply(1)))
    elif args.cmd=="down":
        d.command(["delete","deployment,service,configmap","-l",d.selector,"--ignore-not-found","--wait=true"])
        d.command(["wait","--for=delete","pod","-l",d.selector,"--timeout=240s"])
    elif args.cmd=="status":
        pods=d.pods()
        versions={p["binary_version"] for p in pods}
        ready=bool(pods) and all(p["ready"] for p in pods)
        print(json.dumps(dict(ready=ready,binary_version=next(iter(versions)) if len(versions)==1 else "mixed",pods=pods)))
        return 0 if ready else 1
    elif args.cmd in ("upgrade","rollback"):
        expected=2 if args.cmd=="upgrade" else 1
        if args.to!=expected:
            raise ValueError("incorrect target version")
        d.apply(expected)
    else:
        status,_,raw=call(d.endpoints(1)["admin"][0],"GET","/admin/v1/ledger",d.secret("operator"))
        if status!=200:
            raise RuntimeError(f"ledger export HTTP {status}")
        write(args.out,b"".join(compact(row)+b"\n" for row in json.loads(raw)["rows"]))
    return 0


if __name__=="__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(json.dumps({"error":{"code":"DEPLOY_FAILED","message":str(exc)}}))
        sys.exit(1)
