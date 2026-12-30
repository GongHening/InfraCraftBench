// Grader-side unary RPC client. The administrative socket is never exposed to a submission.
package main

import (
    "context"
    "flag"
    "fmt"
    "io"
    "net"
    "os"
    "time"

    _ "infracraftbench/simaccel/daemon/internal/pb/admin"
    _ "infracraftbench/simaccel/daemon/internal/pb/fabric"
    _ "infracraftbench/simaccel/daemon/internal/pb/v0"
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"
    "google.golang.org/protobuf/encoding/protojson"
    "google.golang.org/protobuf/reflect/protoreflect"
    "google.golang.org/protobuf/reflect/protoregistry"
    "google.golang.org/protobuf/types/dynamicpb"
)

func run() error {
    socket := flag.String("socket", "", "Unix socket")
    service := flag.String("service", "simaccel.admin.v0.SimAccelAdmin", "fully qualified service")
    method := flag.String("method", "GetAdminInfo", "unary method")
    timeout := flag.Duration("timeout", 30*time.Second, "RPC deadline")
    flag.Parse()
    if *socket == "" { return fmt.Errorf("--socket is required") }
    d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(*service))
    if err != nil { return err }
    sd, ok := d.(protoreflect.ServiceDescriptor)
    if !ok { return fmt.Errorf("not a service: %s", *service) }
    md := sd.Methods().ByName(protoreflect.Name(*method))
    if md == nil || md.IsStreamingClient() || md.IsStreamingServer() { return fmt.Errorf("unknown unary method: %s", *method) }
    raw, err := io.ReadAll(io.LimitReader(os.Stdin, 16<<20))
    if err != nil { return err }
    if len(raw) == 0 { raw = []byte("{}") }
    request, response := dynamicpb.NewMessage(md.Input()), dynamicpb.NewMessage(md.Output())
    if err := protojson.Unmarshal(raw, request); err != nil { return err }
    ctx, cancel := context.WithTimeout(context.Background(), *timeout)
    defer cancel()
    conn, err := grpc.DialContext(ctx, "passthrough:///unix", grpc.WithTransportCredentials(insecure.NewCredentials()),
        grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
            return (&net.Dialer{}).DialContext(ctx, "unix", *socket)
        }), grpc.WithBlock())
    if err != nil { return err }
    defer conn.Close()
    if err = conn.Invoke(ctx, "/"+*service+"/"+*method, request, response); err != nil { return err }
    data, err := (protojson.MarshalOptions{UseProtoNames:true, EmitUnpopulated:true}).Marshal(response)
    if err != nil { return err }
    fmt.Println(string(data))
    return nil
}

func main() {
    if err := run(); err != nil { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
}
