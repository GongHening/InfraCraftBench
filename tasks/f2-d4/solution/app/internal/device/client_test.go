// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package device

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	pb "f2ref/internal/pb"
)

// srv is a SimAccel server whose answers the tests set.
type srv struct {
	pb.UnimplementedSimAccelServer
	mu   sync.Mutex
	seen map[string]proto.Message

	info  func() (*pb.GetDeviceInfoResponse, error)
	alloc func() (*pb.AllocBlocksResponse, error)
	step  func() (*pb.StepResponse, error)
	stats func() (*pb.GetStatsResponse, error)
}

func (s *srv) note(op string, m proto.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen == nil {
		s.seen = map[string]proto.Message{}
	}
	s.seen[op] = proto.Clone(m)
}

func (s *srv) request(op string) proto.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[op]
}

var ok = &pb.Status{}

func (s *srv) GetDeviceInfo(_ context.Context, r *pb.GetDeviceInfoRequest) (*pb.GetDeviceInfoResponse, error) {
	s.note("GetDeviceInfo", r)
	if s.info != nil {
		return s.info()
	}
	return &pb.GetDeviceInfoResponse{Status: ok, KvBlocksTotal: 1344}, nil
}

func (s *srv) LoadModel(_ context.Context, r *pb.LoadModelRequest) (*pb.LoadModelResponse, error) {
	s.note("LoadModel", r)
	return &pb.LoadModelResponse{Status: ok, KvBlocksTotal: 1344}, nil
}

func (s *srv) AllocBlocks(_ context.Context, r *pb.AllocBlocksRequest) (*pb.AllocBlocksResponse, error) {
	s.note("AllocBlocks", r)
	if s.alloc != nil {
		return s.alloc()
	}
	return &pb.AllocBlocksResponse{Status: ok, Block: []uint32{0, 1}, BlocksFree: 1342, Epoch: 5}, nil
}

func (s *srv) FreeBlocks(_ context.Context, r *pb.FreeBlocksRequest) (*pb.FreeBlocksResponse, error) {
	s.note("FreeBlocks", r)
	return &pb.FreeBlocksResponse{Status: ok, BlocksFree: 1344}, nil
}

func (s *srv) OpenSeq(_ context.Context, r *pb.OpenSeqRequest) (*pb.OpenSeqResponse, error) {
	s.note("OpenSeq", r)
	return &pb.OpenSeqResponse{Status: ok, Seq: []uint64{11}, Epoch: 5}, nil
}

func (s *srv) CloseSeq(_ context.Context, r *pb.CloseSeqRequest) (*pb.CloseSeqResponse, error) {
	s.note("CloseSeq", r)
	return &pb.CloseSeqResponse{Status: ok, Closed: 1}, nil
}

func (s *srv) Step(_ context.Context, r *pb.StepRequest) (*pb.StepResponse, error) {
	s.note("Step", r)
	if s.step != nil {
		return s.step()
	}
	return &pb.StepResponse{Status: ok, Token: []uint32{42}, StepId: 1, TStepNs: 9}, nil
}

func (s *srv) GetStats(_ context.Context, r *pb.GetStatsRequest) (*pb.GetStatsResponse, error) {
	s.note("GetStats", r)
	if s.stats != nil {
		return s.stats()
	}
	return &pb.GetStatsResponse{Status: ok, Device: &pb.DeviceStats{KvBlocksTotal: 1344, KvBlocksAllocated: 3, SeqsOpen: 1}}, nil
}

func (s *srv) Reset(_ context.Context, r *pb.ResetRequest) (*pb.ResetResponse, error) {
	s.note("Reset", r)
	return &pb.ResetResponse{Status: ok, Epoch: 6, KvBlocksTotal: 1344}, nil
}

// connect serves s on an in-memory listener and returns a client of it.
func connect(t *testing.T, s *srv) *Client {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	pb.RegisterSimAccelServer(g, s)
	go g.Serve(lis)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	c := newClient(conn)
	t.Cleanup(func() { c.Close(); g.Stop() })
	return c
}

func bg() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_ = cancel // the test ends within the timeout
	return ctx
}

func TestEveryCallReachesTheServerWithItsArguments(t *testing.T) {
	s := &srv{}
	c := connect(t, s)
	ctx := bg()

	if _, err := c.GetDeviceInfo(ctx); err != nil {
		t.Fatal(err)
	}
	if v := s.request("GetDeviceInfo").(*pb.GetDeviceInfoRequest).GetClientVersion(); v.GetMajor() != 0 || v.GetMinor() != 1 {
		t.Fatalf("client_version %v, want 0.1", v)
	}
	if _, err := c.LoadModel(ctx, "sim-7b", "v1", "/models/sim-7b-v1"); err != nil {
		t.Fatal(err)
	}
	if r := s.request("LoadModel").(*pb.LoadModelRequest); r.ModelId != "sim-7b" || r.Version != "v1" || r.Path != "/models/sim-7b-v1" {
		t.Fatalf("LoadModel request %v", r)
	}
	a, err := c.AllocBlocks(ctx, 2)
	if err != nil || len(a.Block) != 2 || a.BlocksFree != 1342 || a.Epoch != 5 {
		t.Fatalf("AllocBlocks: %v, %v", a, err)
	}
	if s.request("AllocBlocks").(*pb.AllocBlocksRequest).N != 2 {
		t.Fatal("AllocBlocks n")
	}
	if _, err := c.FreeBlocks(ctx, []uint32{3, 4}, 9); err != nil {
		t.Fatal(err)
	}
	if r := s.request("FreeBlocks").(*pb.FreeBlocksRequest); len(r.Block) != 2 || r.Block[1] != 4 || r.ExpectEpoch != 9 {
		t.Fatalf("FreeBlocks request %v", r)
	}
	spec := &pb.SeqSpec{RequestTag: "t", Model: 1, Sampling: &pb.Sampling{Temperature: 1.5, TopP: 0.5, Seed: 1 << 63}}
	o, err := c.OpenSeq(ctx, []*pb.SeqSpec{spec})
	if err != nil || len(o.Seq) != 1 || o.Seq[0] != 11 {
		t.Fatalf("OpenSeq: %v, %v", o, err)
	}
	if r := s.request("OpenSeq").(*pb.OpenSeqRequest); !proto.Equal(r.Spec[0], spec) {
		t.Fatalf("OpenSeq request %v", r)
	}
	if _, err := c.CloseSeq(ctx, []uint64{11, 12}); err != nil {
		t.Fatal(err)
	}
	if r := s.request("CloseSeq").(*pb.CloseSeqRequest); len(r.Seq) != 2 {
		t.Fatalf("CloseSeq request %v", r)
	}
	step := &pb.StepRequest{Seq: []uint64{11}, Flags: []uint32{1}, Pos: []uint32{0}, NIn: []uint32{2}, Keep: []uint32{0}, NAppend: []uint32{1},
		InTokens: []uint32{5, 6}, AppendBlocks: []uint32{0}}
	sr, err := c.Step(ctx, step)
	if err != nil || len(sr.Token) != 1 || sr.Token[0] != 42 {
		t.Fatalf("Step: %v, %v", sr, err)
	}
	if !proto.Equal(s.request("Step"), step) {
		t.Fatalf("Step request %v", s.request("Step"))
	}
	st, err := c.GetStats(ctx)
	if err != nil || st.KvBlocksAllocated != 3 || st.SeqsOpen != 1 {
		t.Fatalf("GetStats: %v, %v", st, err)
	}
	rr, err := c.Reset(ctx)
	if err != nil || rr.Epoch != 6 {
		t.Fatalf("Reset: %v, %v", rr, err)
	}
}

func TestApplicationErrorKeepsTheReply(t *testing.T) {
	idx := uint32(3)
	s := &srv{alloc: func() (*pb.AllocBlocksResponse, error) {
		return &pb.AllocBlocksResponse{
			Status:     &pb.Status{Code: pb.Code_OUT_OF_MEMORY, Reason: pb.Reason_REASON_NO_FREE_BLOCKS, Index: &idx, Message: "short of blocks"},
			BlocksFree: 7, Epoch: 5}, nil
	}}
	c := connect(t, s)
	resp, err := c.AllocBlocks(bg(), 100)
	if resp == nil || resp.BlocksFree != 7 { // OUT_OF_MEMORY reports blocks_free
		t.Fatalf("reply %v", resp)
	}
	var ae *AppError
	if !errors.As(err, &ae) {
		t.Fatalf("error %T %v, want *AppError", err, err)
	}
	if ae.Op != "AllocBlocks" || ae.Code != pb.Code_OUT_OF_MEMORY || ae.Reason != pb.Reason_REASON_NO_FREE_BLOCKS || ae.Index != 3 || ae.Msg != "short of blocks" {
		t.Fatalf("AppError %+v", ae)
	}
	if Code(err) != pb.Code_OUT_OF_MEMORY || ReasonOf(err) != pb.Reason_REASON_NO_FREE_BLOCKS || IndexOf(err) != 3 {
		t.Fatal("Code, ReasonOf or IndexOf")
	}
	if IsDeviceError(err) || IsIndefinite(err) || IsBusy(err) {
		t.Fatal("OUT_OF_MEMORY is a definite outcome and no device error")
	}
	for _, want := range []string{"AllocBlocks", "OUT_OF_MEMORY", "NO_FREE_BLOCKS", "item 3", "short of blocks"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error text %q lacks %q", err.Error(), want)
		}
	}
}

func TestClassification(t *testing.T) {
	cases := []struct {
		name       string
		status     *pb.Status
		wantCode   pb.Code
		device     bool
		busy       bool
		indefinite bool
	}{
		{"device error", &pb.Status{Code: pb.Code_DEVICE_ERROR, Reason: pb.Reason_REASON_FAULTED}, pb.Code_DEVICE_ERROR, true, false, false},
		{"busy", &pb.Status{Code: pb.Code_BUSY, Reason: pb.Reason_REASON_STEP_IN_FLIGHT}, pb.Code_BUSY, false, true, false},
		{"internal is indefinite", &pb.Status{Code: pb.Code_INTERNAL}, pb.Code_INTERNAL, false, false, true},
		{"unknown code is internal", &pb.Status{Code: pb.Code(99)}, pb.Code_INTERNAL, false, false, true},
		{"aborted", &pb.Status{Code: pb.Code_ABORTED, Reason: pb.Reason_REASON_RESET}, pb.Code_ABORTED, false, false, false},
		{"stale epoch", &pb.Status{Code: pb.Code_STALE_EPOCH, Reason: pb.Reason_REASON_EPOCH}, pb.Code_STALE_EPOCH, false, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &srv{step: func() (*pb.StepResponse, error) { return &pb.StepResponse{Status: tc.status}, nil }}
			c := connect(t, s)
			resp, err := c.Step(bg(), &pb.StepRequest{})
			if err == nil || resp == nil {
				t.Fatalf("err %v resp %v", err, resp)
			}
			if Code(err) != tc.wantCode || IsDeviceError(err) != tc.device || IsBusy(err) != tc.busy || IsIndefinite(err) != tc.indefinite {
				t.Fatalf("code %v device %v busy %v indefinite %v", Code(err), IsDeviceError(err), IsBusy(err), IsIndefinite(err))
			}
		})
	}
}

func TestReplyWithoutStatusIsNotTrusted(t *testing.T) {
	s := &srv{step: func() (*pb.StepResponse, error) { return &pb.StepResponse{Token: []uint32{1}}, nil }}
	c := connect(t, s)
	_, err := c.Step(bg(), &pb.StepRequest{})
	if err == nil || Code(err) != pb.Code_INTERNAL || !IsIndefinite(err) {
		t.Fatalf("a reply without a status: %v", err)
	}
}

func TestTransportFailureIsIndefinite(t *testing.T) {
	s := &srv{step: func() (*pb.StepResponse, error) { return nil, status.Error(codes.Unavailable, "gone") }}
	c := connect(t, s)
	resp, err := c.Step(bg(), &pb.StepRequest{})
	if resp != nil || err == nil {
		t.Fatalf("resp %v err %v", resp, err)
	}
	if !IsIndefinite(err) || IsDeviceError(err) || IsBusy(err) || Code(err) != pb.Code_INTERNAL || IndexOf(err) != -1 {
		t.Fatalf("classification of a transport error: indefinite %v code %v", IsIndefinite(err), Code(err))
	}
	if st, ok := status.FromError(err); !ok || st.Code() != codes.Unavailable { // the gRPC status stays visible
		t.Fatalf("status: %v %v", st, ok)
	}
	if !strings.Contains(err.Error(), "Step") {
		t.Fatalf("error text %q does not name the call", err.Error())
	}
}

func TestDeadlineIsIndefinite(t *testing.T) {
	s := &srv{step: func() (*pb.StepResponse, error) {
		time.Sleep(300 * time.Millisecond)
		return &pb.StepResponse{Status: ok}, nil
	}}
	c := connect(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := c.Step(ctx, &pb.StepRequest{})
	if err == nil || !IsIndefinite(err) {
		t.Fatalf("err %v", err)
	}
}

func TestNilAndForeignErrors(t *testing.T) {
	if Code(nil) != pb.Code_OK || IsIndefinite(nil) || IsDeviceError(nil) || IsBusy(nil) || IndexOf(nil) != -1 || ReasonOf(nil) != pb.Reason_REASON_UNSPECIFIED {
		t.Fatal("nil error")
	}
	e := errors.New("something else")
	if Code(e) != pb.Code_INTERNAL || !IsIndefinite(e) {
		t.Fatal("foreign error")
	}
}

func TestGetStatsWithoutDeviceStats(t *testing.T) {
	s := &srv{stats: func() (*pb.GetStatsResponse, error) { return &pb.GetStatsResponse{Status: ok}, nil }}
	c := connect(t, s)
	if _, err := c.GetStats(bg()); err == nil || Code(err) != pb.Code_INTERNAL {
		t.Fatalf("err %v", err)
	}
}

func TestGetStatsError(t *testing.T) {
	s := &srv{stats: func() (*pb.GetStatsResponse, error) {
		return &pb.GetStatsResponse{Status: &pb.Status{Code: pb.Code_LIMIT_EXCEEDED, Reason: pb.Reason_REASON_QUEUE_FULL}}, nil
	}}
	c := connect(t, s)
	st, err := c.GetStats(bg())
	if st != nil || Code(err) != pb.Code_LIMIT_EXCEEDED {
		t.Fatalf("st %v err %v", st, err)
	}
}

// ---- the real socket ----

func socketDir(t *testing.T) string {
	t.Helper()
	home := os.Getenv("F2REF_HOME")
	if home == "" {
		t.Skip("set F2REF_HOME to a short path for Unix sockets")
	}
	base := filepath.Join(home, "t")
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(base, "dev")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func serveUnix(t *testing.T, path string, s *srv) *grpc.Server {
	t.Helper()
	lis, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	pb.RegisterSimAccelServer(g, s)
	go g.Serve(lis)
	t.Cleanup(g.Stop)
	return g
}

func TestDialUnixSocket(t *testing.T) {
	dir := socketDir(t)
	path := filepath.Join(dir, "d.sock")
	serveUnix(t, path, &srv{})
	c, err := Dial(path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	info, err := c.GetDeviceInfo(bg())
	if err != nil || info.KvBlocksTotal != 1344 {
		t.Fatalf("info %v err %v", info, err)
	}
}

// The daemon may come up after the client: the first calls fail, and the client finds the socket soon after it appears.
func TestDialFindsASocketThatAppearsLater(t *testing.T) {
	dir := socketDir(t)
	path := filepath.Join(dir, "late.sock")
	c, err := Dial(path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.GetDeviceInfo(ctx); err == nil || !IsIndefinite(err) {
		t.Fatalf("a call without a socket: %v", err)
	}
	serveUnix(t, path, &srv{})
	deadline := time.Now().Add(5 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := c.GetDeviceInfo(ctx)
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the client did not find the socket: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestDialRelativePathAndMissingSocketDoNotFailEarly(t *testing.T) {
	c, err := Dial("relative/none.sock")
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if _, err := c.GetDeviceInfo(bg()); err == nil { // a closed client fails its calls
		t.Fatal("call on a closed client succeeded")
	}
}
