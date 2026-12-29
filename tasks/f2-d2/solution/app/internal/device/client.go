// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package device is the client of the SimAccel device: one gRPC connection over the device's Unix socket and one method per call
// that the engine makes (interfaces/simaccel.proto, interface 0.1 subset; the device of this task announces no capability).
//
// A call whose reply carries a status other than OK returns the reply together with an *AppError, so that the caller can still
// read the fields that the device fills on a failure (AllocBlocks reports blocks_free on OUT_OF_MEMORY). A call that fails in
// the transport (gRPC status other than OK) returns a nil reply and the gRPC error: its outcome is indefinite (card, Section 7.4).
package device

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	pb "f2ref/internal/pb"
)

// The interface version that the client announces in the handshake. The reference only uses calls of interface 0.1, and a daemon
// refuses a client whose minor version is higher than its own, so 0.1 shakes hands with every daemon of this task (0.1 to 0.3).
const (
	clientMajor = 0
	clientMinor = 1
)

// Client is the connection to one device. It is safe for concurrent use.
type Client struct {
	conn *grpc.ClientConn
	rpc  pb.SimAccelClient
}

// Dial prepares the connection to the device socket at socketPath (an absolute path, or a path relative to the working directory).
// It does not connect: the first call does. The channel makes no keepalive pings (the daemon refuses pings at intervals below
// 1 s), and it retries a refused connect after 1 s at most, so a daemon that comes up late is found quickly.
func Dial(socketPath string) (*Client, error) {
	target := "unix:" + socketPath
	if strings.HasPrefix(socketPath, "/") {
		target = "unix://" + socketPath
	}
	conn, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
		}))
	if err != nil {
		return nil, fmt.Errorf("device: dial %s: %w", socketPath, err)
	}
	return newClient(conn), nil
}

func newClient(conn *grpc.ClientConn) *Client {
	return &Client{conn: conn, rpc: pb.NewSimAccelClient(conn)}
}

// Close closes the connection; calls in flight fail.
func (c *Client) Close() error { return c.conn.Close() }

// AppError is a reply whose status is not OK: the device processed the call and refused it (or failed). Except for INTERNAL it is a
// definite outcome: the call changed nothing.
type AppError struct {
	Op     string    // the call: "Step", "OpenSeq", ...
	Code   pb.Code   // an unknown code is INTERNAL (card, Section 12)
	Reason pb.Reason // REASON_UNSPECIFIED when the code says it all
	Index  int       // the offending item (Status.index), -1 when the reply has none
	Msg    string    // Status.message: for logs, not part of the contract
}

func (e *AppError) Error() string {
	s := fmt.Sprintf("simaccel %s: %s", e.Op, e.Code)
	if e.Reason != pb.Reason_REASON_UNSPECIFIED {
		s += "/" + strings.TrimPrefix(e.Reason.String(), "REASON_")
	}
	if e.Index >= 0 {
		s += fmt.Sprintf(" (item %d)", e.Index)
	}
	if e.Msg != "" {
		s += ": " + e.Msg
	}
	return s
}

// Code returns the application code of err: OK for nil, the code of an *AppError, INTERNAL for anything else (a transport error).
func Code(err error) pb.Code {
	if err == nil {
		return pb.Code_OK
	}
	var ae *AppError
	if errors.As(err, &ae) {
		return ae.Code
	}
	return pb.Code_INTERNAL
}

// ReasonOf returns the reason of an *AppError and REASON_UNSPECIFIED for anything else.
func ReasonOf(err error) pb.Reason {
	var ae *AppError
	if errors.As(err, &ae) {
		return ae.Reason
	}
	return pb.Reason_REASON_UNSPECIFIED
}

// IndexOf returns the Status.index of an *AppError and -1 when there is none or err is another error.
func IndexOf(err error) int {
	var ae *AppError
	if errors.As(err, &ae) {
		return ae.Index
	}
	return -1
}

// IsDeviceError reports whether err is a reply with the code DEVICE_ERROR: the device is faulted until Reset.
func IsDeviceError(err error) bool {
	var ae *AppError
	return errors.As(err, &ae) && ae.Code == pb.Code_DEVICE_ERROR
}

// IsBusy reports whether err is a reply with the code BUSY (a Step or a load is in flight).
func IsBusy(err error) bool {
	var ae *AppError
	return errors.As(err, &ae) && ae.Code == pb.Code_BUSY
}

// IsIndefinite reports whether the outcome of the failed call is unknown (card, Section 7.4): the gRPC status was not OK
// (UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED, ...), or the device answered INTERNAL.
func IsIndefinite(err error) bool {
	if err == nil {
		return false
	}
	var ae *AppError
	if errors.As(err, &ae) {
		return ae.Code == pb.Code_INTERNAL
	}
	return true
}

// statusError turns the status of a reply into an *AppError (nil for OK). A reply without a status is not trusted: the caller could
// not tell whether the call did anything, so it is INTERNAL (an indefinite outcome).
func statusError(op string, st *pb.Status) error {
	if st == nil {
		return &AppError{Op: op, Code: pb.Code_INTERNAL, Index: -1, Msg: "reply without a status"}
	}
	code := st.GetCode()
	if code == pb.Code_OK {
		return nil
	}
	if _, known := pb.Code_name[int32(code)]; !known {
		code = pb.Code_INTERNAL
	}
	idx := -1
	if st.Index != nil {
		idx = int(*st.Index)
	}
	return &AppError{Op: op, Code: code, Reason: st.GetReason(), Index: idx, Msg: st.GetMessage()}
}

// transportError names the call in a failure of the transport.
func transportError(op string, err error) error {
	return fmt.Errorf("simaccel %s: %w", op, err)
}

// GetDeviceInfo is the handshake and the read of the static facts. client_version is 0.1.
func (c *Client) GetDeviceInfo(ctx context.Context) (*pb.GetDeviceInfoResponse, error) {
	resp, err := c.rpc.GetDeviceInfo(ctx, &pb.GetDeviceInfoRequest{ClientVersion: &pb.Version{Major: clientMajor, Minor: clientMinor}})
	if err != nil {
		return nil, transportError("GetDeviceInfo", err)
	}
	return resp, statusError("GetDeviceInfo", resp.GetStatus())
}

// LoadModel loads a model release: modelID is the family ("sim-7b"), version the version ("v1"), path empty or the model store path.
func (c *Client) LoadModel(ctx context.Context, modelID, version, path string) (*pb.LoadModelResponse, error) {
	resp, err := c.rpc.LoadModel(ctx, &pb.LoadModelRequest{ModelId: modelID, Version: version, Path: path})
	if err != nil {
		return nil, transportError("LoadModel", err)
	}
	return resp, statusError("LoadModel", resp.GetStatus())
}

// AllocBlocks takes n blocks from the pool (all or nothing). On OUT_OF_MEMORY the reply (blocks_free) comes with the error.
func (c *Client) AllocBlocks(ctx context.Context, n uint32) (*pb.AllocBlocksResponse, error) {
	resp, err := c.rpc.AllocBlocks(ctx, &pb.AllocBlocksRequest{N: n})
	if err != nil {
		return nil, transportError("AllocBlocks", err)
	}
	return resp, statusError("AllocBlocks", resp.GetStatus())
}

// FreeBlocks returns blocks to the pool (all or nothing). expectEpoch 0 is "do not check".
func (c *Client) FreeBlocks(ctx context.Context, blocks []uint32, expectEpoch uint64) (*pb.FreeBlocksResponse, error) {
	resp, err := c.rpc.FreeBlocks(ctx, &pb.FreeBlocksRequest{Block: blocks, ExpectEpoch: expectEpoch})
	if err != nil {
		return nil, transportError("FreeBlocks", err)
	}
	return resp, statusError("FreeBlocks", resp.GetStatus())
}

// OpenSeq opens one sequence per spec (all or nothing); the handles come back in the order of the specs.
func (c *Client) OpenSeq(ctx context.Context, specs []*pb.SeqSpec) (*pb.OpenSeqResponse, error) {
	resp, err := c.rpc.OpenSeq(ctx, &pb.OpenSeqRequest{Spec: specs})
	if err != nil {
		return nil, transportError("OpenSeq", err)
	}
	return resp, statusError("OpenSeq", resp.GetStatus())
}

// CloseSeq forgets sequences (tolerant: unknown handles are counted, not refused). It frees no block.
func (c *Client) CloseSeq(ctx context.Context, seqs []uint64) (*pb.CloseSeqResponse, error) {
	resp, err := c.rpc.CloseSeq(ctx, &pb.CloseSeqRequest{Seq: seqs})
	if err != nil {
		return nil, transportError("CloseSeq", err)
	}
	return resp, statusError("CloseSeq", resp.GetStatus())
}

// Step runs one batch; the call blocks for the modelled T_step. Repeating an identical request after an indefinite outcome is safe.
func (c *Client) Step(ctx context.Context, req *pb.StepRequest) (*pb.StepResponse, error) {
	resp, err := c.rpc.Step(ctx, req)
	if err != nil {
		return nil, transportError("Step", err)
	}
	return resp, statusError("Step", resp.GetStatus())
}

// GetStats reads the device-wide gauges (never waits for the device).
func (c *Client) GetStats(ctx context.Context) (*pb.DeviceStats, error) {
	resp, err := c.rpc.GetStats(ctx, &pb.GetStatsRequest{})
	if err != nil {
		return nil, transportError("GetStats", err)
	}
	if err := statusError("GetStats", resp.GetStatus()); err != nil {
		return nil, err
	}
	if resp.Device == nil {
		return nil, &AppError{Op: "GetStats", Code: pb.Code_INTERNAL, Index: -1, Msg: "reply without device stats"}
	}
	return resp.Device, nil
}

// Reset discards everything on the device except the weights (new epoch, all blocks free, all sequences closed). It can fail only
// in the transport; repeat it until it answers.
func (c *Client) Reset(ctx context.Context) (*pb.ResetResponse, error) {
	resp, err := c.rpc.Reset(ctx, &pb.ResetRequest{})
	if err != nil {
		return nil, transportError("Reset", err)
	}
	return resp, statusError("Reset", resp.GetStatus())
}
