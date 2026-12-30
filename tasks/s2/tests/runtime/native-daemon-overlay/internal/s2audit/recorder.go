// Package s2audit records private native failures and committed Reset clocks.
package s2audit

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"

	pb "infracraftbench/simaccel/daemon/internal/pb/v0"
	"infracraftbench/simaccel/daemon/internal/timing"
	"google.golang.org/grpc"
)

type Recorder struct {
	mu   sync.Mutex
	file *os.File
	out  *json.Encoder
}

func Open(path string) (*Recorder, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	return &Recorder{file: file, out: json.NewEncoder(file)}, nil
}

func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.file.Sync(); err != nil {
		r.file.Close()
		return err
	}
	return r.file.Close()
}

type Record struct {
	Kind       string   `json:"kind"`
	AtNs       int64    `json:"at_ns"`
	OldEpoch   uint64   `json:"old_epoch,omitempty"`
	NewEpoch   uint64   `json:"new_epoch,omitempty"`
	Method     string   `json:"method,omitempty"`
	Code       int32    `json:"code,omitempty"`
	Reason     int32    `json:"reason,omitempty"`
	ReasonName string   `json:"reason_name,omitempty"`
	Sequences  []uint64 `json:"sequences,omitempty"`
	Tags       []string `json:"tags,omitempty"`
}

func (r *Recorder) append(record Record) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.out.Encode(record); err != nil {
		// Abort the instrumented evaluator device rather than losing audit rows.
		fmt.Fprintln(os.Stderr, "S2 private native audit write failed:", err)
		os.Exit(3)
	}
}

func (r *Recorder) Reset(at int64, previous, current uint64) {
	r.append(Record{Kind: "reset", AtNs: at, OldEpoch: previous, NewEpoch: current})
}

func (r *Recorder) Observe(ctx context.Context, req any, info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler) (any, error) {
	reply, err := handler(ctx, req)
	if opened, ok := reply.(*pb.OpenSeqResponse); ok && opened.GetStatus().GetCode() == pb.Code_OK {
		r.append(Record{Kind: "open", AtNs: timing.Now(), NewEpoch: opened.GetEpoch(), Sequences: opened.GetSeq()})
		return reply, err
	}
	message, ok := reply.(interface{ GetStatus() *pb.Status })
	if !ok || message.GetStatus().GetCode() == pb.Code_OK {
		return reply, err
	}
	status := message.GetStatus()
	row := Record{Kind: "rpc-error", AtNs: timing.Now(), Method: info.FullMethod,
		Code: int32(status.GetCode()), Reason: int32(status.GetReason()), ReasonName: status.GetReason().String()}
	switch arg := req.(type) {
	case *pb.OpenSeqRequest:
		for _, spec := range arg.GetSpec() {
			row.Tags = append(row.Tags, spec.GetRequestTag())
		}
	case *pb.CloseSeqRequest:
		row.Sequences = arg.GetSeq()
	case *pb.StepRequest:
		row.Sequences = arg.GetSeq()
	}
	r.append(row)
	return reply, err
}
