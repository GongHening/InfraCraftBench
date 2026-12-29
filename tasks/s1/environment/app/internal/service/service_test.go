// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
    "encoding/base64"
    "testing"
)

func TestObjectAndKVNamespacesDoNotAlias(t *testing.T) {
    key:=base64.StdEncoding.EncodeToString([]byte{0,255,1})
    kv,err:=StorageKey(Request{Op:"get",Key:key})
    if err!=nil { t.Fatal(err) }
    object,err:=StorageKey(Request{Op:"object_get",Key:key})
    if err!=nil { t.Fatal(err) }
    if kv==object { t.Fatal("namespace collision") }
}

func TestPlacementHasThreeDistinctMembersAndCoversAllShards(t *testing.T) {
    server:=&Server{Config:Config{Nodes:[]Node{{ID:"d1",Role:"data"},{ID:"d2",Role:"data"},{ID:"d3",Role:"data"},{ID:"d4",Role:"data"},{ID:"d5",Role:"data"}}}}
    routes:=server.routes()
    if len(routes)!=16 { t.Fatal("lost shard") }
    for _,route:=range routes {
        set:=map[string]bool{}
        for _,replica:=range route.Replicas { set[replica]=true }
        if len(set)!=3 || route.Leader!=route.Replicas[0] { t.Fatal("bad placement",route) }
    }
}
