// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	pb "f2ref/internal/pb"
	"f2ref/internal/shared"
)

// nullDev answers every call at once and does no work: with it the time per Step is the engine's own.
type nullDev struct {
	next  atomic.Uint64
	steps atomic.Int64
}

func (d *nullDev) GetDeviceInfo(context.Context) (*pb.GetDeviceInfoResponse, error) {
	mi := &pb.ModelInfo{Model: 1, ModelId: "sim-7b", Version: "v1", MaxContext: 8192, MaxBlocksPerSeq: 512, TStepMaxNs: 3_000_000_000}
	return &pb.GetDeviceInfoResponse{Status: &pb.Status{}, InterfaceVersion: &pb.Version{Minor: 3}, CoreSemantics: "simaccel-core/v0",
		State: pb.DeviceState_DEVICE_STATE_READY, Epoch: 1, BlockTokens: 16, KvBlocksTotal: 100000, TimeScale: 1, EosToken: 2,
		VocabFingerprint: 1, Limits: &pb.Limits{MaxBatch: 1024, MaxStepTokens: 8192, MaxOpenSeqs: 4096}, Loaded: []*pb.ModelInfo{mi},
		Available: []*pb.ModelInfo{mi}}, nil
}
func (d *nullDev) LoadModel(context.Context, string, string, string) (*pb.LoadModelResponse, error) {
	return &pb.LoadModelResponse{Status: &pb.Status{}}, nil
}
func (d *nullDev) AllocBlocks(_ context.Context, n uint32) (*pb.AllocBlocksResponse, error) {
	b := make([]uint32, n)
	return &pb.AllocBlocksResponse{Status: &pb.Status{}, Block: b, BlocksFree: 100000 - n, Epoch: 1}, nil
}
func (d *nullDev) FreeBlocks(context.Context, []uint32, uint64) (*pb.FreeBlocksResponse, error) {
	return &pb.FreeBlocksResponse{Status: &pb.Status{}, BlocksFree: 100000}, nil
}
func (d *nullDev) OpenSeq(_ context.Context, specs []*pb.SeqSpec) (*pb.OpenSeqResponse, error) {
	seq := make([]uint64, len(specs))
	for i := range seq {
		seq[i] = d.next.Add(1)
	}
	return &pb.OpenSeqResponse{Status: &pb.Status{}, Seq: seq, Epoch: 1}, nil
}
func (d *nullDev) CloseSeq(context.Context, []uint64) (*pb.CloseSeqResponse, error) {
	return &pb.CloseSeqResponse{Status: &pb.Status{}}, nil
}
func (d *nullDev) Step(_ context.Context, r *pb.StepRequest) (*pb.StepResponse, error) {
	d.steps.Add(1)
	tok := make([]uint32, len(r.Seq))
	for i := range tok {
		tok[i] = 16 + 'a'
	}
	return &pb.StepResponse{Status: &pb.Status{}, Token: tok, Epoch: 1}, nil
}
func (d *nullDev) GetStats(context.Context) (*pb.DeviceStats, error) {
	return &pb.DeviceStats{State: pb.DeviceState_DEVICE_STATE_READY, Epoch: 1, KvBlocksTotal: 100000}, nil
}
func (d *nullDev) Reset(context.Context) (*pb.ResetResponse, error) {
	return &pb.ResetResponse{Status: &pb.Status{}, Epoch: 1}, nil
}
func (d *nullDev) Close() error { return nil }

// BenchmarkStep256 is the engine's own time per Step for a batch of 256 decoding jobs (the call to the device costs nothing here).
func BenchmarkStep256(b *testing.B) {
	dev := &nullDev{}
	e := New(dev, Config{ModelID: "sim-7b-v1", VocabFingerprint: 1, NewStream: refFactory(byteTokens()), FormWindow: time.Millisecond, IdlePoll: time.Hour})
	e.Start()
	for !e.Started() {
		time.Sleep(time.Millisecond)
	}
	defer e.Close(context.Background())
	const jobs, steps = 256, 2000 // run it with -benchtime=1x
	hs := make([]*shared.Handle, jobs)
	for i := range hs {
		h, err := e.Submit(&shared.Job{Tag: "bench", Prompt: promptFor("bench", 40), MaxTokens: steps + 1})
		if err != nil {
			b.Fatal(err)
		}
		hs[i] = h
	}
	b.ResetTimer()
	start := dev.steps.Load()
	for _, h := range hs {
		for range h.Events {
		}
	}
	b.StopTimer()
	n := dev.steps.Load() - start
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n), "ns/Step")
}
