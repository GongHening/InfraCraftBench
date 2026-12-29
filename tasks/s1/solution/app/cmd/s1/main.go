// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import (
    "context"
    "flag"
    "log"
    "net/http"
    "net/url"
    "os"
    "os/signal"
    "syscall"
    "time"
    "infracraftbench.local/harborstone/internal/service"
)

func main() {
    config:=flag.String("config","config/local.json","inventory JSON")
    node:=flag.String("node","g1","inventory node id")
    flag.Parse()
    s,err:=service.Load(*config,*node)
    if err!=nil { log.Fatal(err) }
    defer s.Close()
    address,err:=url.Parse(s.Self.URL)
    if err!=nil { log.Fatal(err) }
    listen:=os.Getenv("S1_LISTEN_ADDR")
    if listen=="" { listen=address.Host }
    server:=&http.Server{Addr:listen,Handler:s.Handler(),ReadHeaderTimeout:5*time.Second,IdleTimeout:30*time.Second}
    done:=make(chan os.Signal,1)
    signal.Notify(done,syscall.SIGINT,syscall.SIGTERM)
    go func(){
        <-done
        ctx,cancel:=context.WithTimeout(context.Background(),10*time.Second)
        defer cancel()
        if err:=server.Shutdown(ctx); err!=nil { _=server.Close() }
    }()
    s.LogStart()
    if err=server.ListenAndServe(); err!=nil && err!=http.ErrServerClosed { log.Fatal(err) }
}
