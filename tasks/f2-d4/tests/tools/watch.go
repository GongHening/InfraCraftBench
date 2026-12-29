// Sample one request's existing trusted SimAccel TagStats over a persistent socket.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"time"

	admin "infracraftbench/simaccel/daemon/internal/pb/admin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func watch() error {
	socket := flag.String("socket", "", "private device administration socket")
	tag := flag.String("tag", "", "request tag")
	prefill := flag.Uint64("prefill", 0, "prefill counter while preempted")
	sampled := flag.Uint64("sampled", 0, "sampled token counter while preempted")
	timeout := flag.Duration("timeout", 24*time.Second, "observation deadline")
	flag.Parse()
	if *socket == "" || *tag == "" || *sampled == 0 || *timeout <= 0 {
		return errors.New("need a socket, tag, sampled history, and positive deadline")
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	conn, err := grpc.DialContext(ctx, "passthrough:///unix",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", *socket)
		}), grpc.WithBlock())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := admin.NewSimAccelAdminClient(conn)
	out := json.NewEncoder(os.Stdout)
	if err := out.Encode(map[string]bool{"ready": true}); err != nil {
		return err
	}

	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			reply, err := client.GetTagStats(ctx, &admin.GetTagStatsRequest{Tag: []string{*tag}})
			if err != nil {
				return err
			}
			if len(reply.GetTag()) != 1 || !reply.GetTag()[0].GetKnown() {
				return errors.New("selected tag is missing from the trusted device")
			}
			live := reply.GetTag()[0]
			if live.GetTokensProduced() > *sampled {
				return out.Encode(map[string]any{"missed": true, "live": live})
			}
			if live.GetSeqsOpen() > 0 && live.GetPrefillTokens() > *prefill && live.GetTokensProduced() == *sampled {
				return out.Encode(map[string]any{"missed": false, "live": live})
			}
		}
	}
}

func main() {
	if err := watch(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
