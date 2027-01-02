package main

import (
    "encoding/binary"
    "io"
    "net"
    "sync"
    "time"
    "kvref/internal/proto"
)

func(s *Service) listen(port string,router bool)error{
    ln,e:=net.Listen("tcp",net.JoinHostPort(s.bind,port));if e!=nil{return e}
    s.listeners=append(s.listeners,ln)
    s.acceptWG.Add(1)
    go func() {
        defer s.acceptWG.Done()
        for {
            c, err := ln.Accept()
            if err != nil {
                return
            }
            s.kvMu.Lock()
            s.kvConns[c] = struct{}{}
            s.kvWG.Add(1)
            s.kvMu.Unlock()
            go func() {
                s.connections.Add(1)
                s.meters.AdjustConnections(1)
                defer func() {
                    c.Close()
                    s.connections.Add(-1)
                    s.meters.AdjustConnections(-1)
                    s.kvMu.Lock()
                    delete(s.kvConns, c)
                    s.kvMu.Unlock()
                    s.kvWG.Done()
                }()
                s.serveKVP(c, router)
            }()
        }
    }()
    return nil
}
func (s *Service) decode(sc *proto.Schema,op int,flags uint16,b []byte)(Request,int){
    r:=proto.Reader{B:b};q:=Request{Op:op}
    has:=func(f string)bool{return flags&sc.FlagMasks[op][f]!=0}
    switch op {
    case proto.OpGet,proto.OpPut,proto.OpDelete:
        q.Key=r.Bytes();if op==proto.OpPut{q.Value=r.Bytes()}
        q.Cond,q.Session=has("CONDITIONAL"),has("SESSION")
        if q.Cond{q.Expected=r.U64()};if has("TTL"){q.TTL=r.U64()};if q.Session{q.Client=r.U64();q.Seq=r.U64()}
    case proto.OpScan:q.Start,q.End,q.Limit,q.Cursor=r.Bytes(),r.Bytes(),int(r.U32()),r.Bytes()
    }
    q.HasEpoch=has("ROUTE");if q.HasEpoch{q.Epoch=r.U64()}
    if !r.Done(){return q,proto.StBadRequest}
    if len(q.Key)>sc.KeyMax{return q,proto.StKeyTooLarge};if len(q.Value)>sc.ValueMax{return q,proto.StValueTooLarge}
    if (op==proto.OpGet||op==proto.OpPut||op==proto.OpDelete)&&len(q.Key)==0 || has("TTL")&&q.TTL==0 || q.Session&&(q.Client==0||q.Seq==0){return q,proto.StBadRequest}
    if op==proto.OpScan&&(len(q.Start)>sc.KeyMax||len(q.End)>sc.KeyMax||len(q.Cursor)>sc.CursorMax||q.Limit<sc.ScanMin||q.Limit>sc.ScanMax){return q,proto.StBadRequest}
    return q,proto.StOK
}
func(s *Service) serveKVP(c net.Conn,router bool){
    sc:=s.schema;hello:=false;var granted uint64
    read := func(dst []byte) error {
        // A reply or a wait for queue space can outlast the idle deadline
        // even when the next frame has already arrived in the socket.
        if s.draining.Load() && len(dst) != 0 {
            if err := c.SetReadDeadline(time.Now().Add(drainReadIdle)); err != nil {return err}
        }
        _, err := io.ReadFull(c, dst)
        return err
    }
    var writing sync.Mutex
    send:=func(op int,opcode byte,id uint64,r Result,fields func(*proto.Writer),t time.Time)bool{
        w:=proto.Writer{};idx:=sc.BeginFrame(&w,opcode|sc.RespBit,id);w.U16(uint16(r.Status))
        if r.Status!=proto.StOK{w.Str("");if r.Status==proto.StNotLeader{w.Str(r.Hint)};if r.Status==wrongShard{w.U64(r.Epoch);w.Str(r.Hint)}}else if fields!=nil{fields(&w)}
        sc.EndFrame(&w,idx,0);writing.Lock();defer writing.Unlock()
        _,e:=c.Write(w.B);if e==nil{s.meters.Response(op,r.Status,time.Since(t))};return e==nil
    }
    // Reserve room before reading more frames. Large requests consume their actual body
    // lengths. A read/scan may materialize one whole response, so reserve that upper bound.
    var workers sync.WaitGroup;defer workers.Wait()
    var queue sync.Mutex;cv:=sync.NewCond(&queue);pending,held:=0,0
    for{
        var h [18]byte
        if read(h[:4])!=nil{return}
        size:=sc.PayloadLen(binary.BigEndian.Uint32(h[:4]));if size<14{return}
        if read(h[4:])!=nil{return}
        if binary.BigEndian.Uint16(h[4:])!=sc.Magic{return}
        op,opcode:=sc.OpByCode[h[7]],h[7];label:=op;if label<0{label=proto.OpUnknown}
        id,flags:=binary.BigEndian.Uint64(h[10:]),binary.BigEndian.Uint16(h[8:])
        if size>int64(sc.MaxFrame){send(label,opcode,id,Result{Status:proto.StFrameTooLarge},nil,time.Now());return}
        cost:=int(size);if op==proto.OpGet||op==proto.OpScan{cost+=sc.MaxFrame}
        queue.Lock();for held+cost>16<<20 || pending>=512 {cv.Wait()};queue.Unlock()
        b:=make([]byte,size-14);if read(b)!=nil{return};start:=time.Now()
        if !hello{
            if op!=proto.OpHello||flags!=0{send(label,opcode,id,Result{Status:proto.StBadRequest},nil,start);return}
            r:=proto.Reader{B:b};minV,maxV:=r.U8(),r.U8();caps:=r.U64();name:=r.Bytes()
            if !r.Done()||len(name)>sc.NameMax{send(op,opcode,id,Result{Status:proto.StBadRequest},nil,start);return}
            if minV>1||maxV<1{send(op,opcode,id,Result{Status:proto.StUnsupported},nil,start);return}
            granted=caps&sc.CapMask;hello=true
            if !send(op,opcode,id,Result{},func(w *proto.Writer){w.U8(1);w.U64(granted);w.U32(uint32(sc.MaxFrame));w.Str("shardkv")},start){return};continue
        }
        st:=proto.StOK
        switch{case opcode&sc.RespBit!=0:st=proto.StBadRequest
        case op<0:st=proto.StUnsupported
        case h[6]!=1||op==proto.OpHello||flags &^ sc.FlagAll[op]!=0:st=proto.StBadRequest
        default:needed:=sc.OpCap[op];for bit,cap:=range sc.FlagCap[op]{if flags&bit!=0{needed|=cap}}
            if needed &^ granted!=0{st=proto.StUnsupported}}
        var q Request;if st==proto.StOK{q,st=s.decode(sc,op,flags,b)}
        if st!=proto.StOK{if !send(label,opcode,id,Result{Status:st},nil,start){return};continue}
        if op==proto.OpPing {if !send(op,opcode,id,Result{},nil,start){return};continue}
        if op==proto.OpStats {live,used:=s.totals(s.table.Load());if !send(op,opcode,id,Result{},func(w *proto.Writer){w.U64(uint64(live));w.U64(uint64(used));w.U64(uint64(s.inv.Config.Capacity));w.U64(uint64(s.connections.Load()))},start){return};continue}
        queue.Lock();held+=cost;pending++;queue.Unlock();workers.Add(1)
        go func(){defer func(){queue.Lock();held-=cost;pending--;cv.Broadcast();queue.Unlock();workers.Done()}()
            r:=s.route(q,router)
            send(op,opcode,id,r,func(w *proto.Writer){switch op{case proto.OpGet:w.U64(r.Version);w.Bytes(r.Value);case proto.OpPut,proto.OpDelete:w.U64(r.Version);case proto.OpScan:w.U32(uint32(len(r.Entries)));for _,e:=range r.Entries{w.Str(e.Key);w.U64(e.Version);w.Bytes(e.Value)};w.Bytes(r.Cursor)}},start)
        }()
    }
}
