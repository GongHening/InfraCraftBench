// Package server implements the SUT-facing gRPC service simaccel.v0.SimAccel on top of package dev. It translates
// messages and statuses and does nothing else: the semantics (ordering, waiting, timing, faults) are the device's.
package server

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"infracraftbench/simaccel/daemon/internal/dev"
	pb "infracraftbench/simaccel/daemon/internal/pb/v0"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/timing"
)

// InterfaceMajor and InterfaceMinor are the interface version this daemon serves (simaccel.proto 0.3).
const (
	InterfaceMajor = 0
	InterfaceMinor = 3
)

// Params are the static facts GetDeviceInfo reports besides the device snapshot.
type Params struct {
	Build        string
	CoreFP       uint64
	MaxQueued    uint32
	Available    []sac.ModelInfo // the device model table: handle 0
	MaxTagLen    uint32
	Capabilities []string
	// AvailableLoras are the adapter releases the device may load (GetDeviceInfo.available_loras); nil without adapter slots.
	AvailableLoras []dev.AvailableLora
}

// Server is the SimAccel service of one device.
type Server struct {
	pb.UnimplementedSimAccelServer
	d *dev.Device
	p Params
}

// New creates the service.
func New(d *dev.Device, p Params) *Server {
	if p.MaxTagLen == 0 {
		p.MaxTagLen = uint32(sac.TagMax)
	}
	return &Server{d: d, p: p}
}

func pbStatus(s dev.Status) *pb.Status {
	st := &pb.Status{Code: pb.Code(s.Code), Reason: pb.Reason(s.Reason), Message: s.Message}
	if s.Index >= 0 {
		idx := uint32(s.Index)
		st.Index = &idx
	}
	return st
}

var rateLimited = dev.Status{Code: sac.ErrLimitExceeded, Reason: sac.ReasonQueueFull, Index: -1,
	Message: "too many calls per second"}

// ctxErr is the error of a handler whose call ended before it could be answered (the device said it did nothing for it). It is never
// nil: a handler that returned (nil, nil) would send a message without a Status, which a client reads as OK. By the time a call has
// ended its context mostly says so; but gRPC reports a deadline that has passed, and a connection that is closing, a little before
// the context shows it, so when it does not the deadline decides, and else the call was cancelled.
func ctxErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if dl, ok := ctx.Deadline(); ok && !time.Now().Before(dl) {
		return status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error())
	}
	return status.Error(codes.Canceled, "the call ended before it could be answered")
}

func pbModel(m sac.ModelInfo) *pb.ModelInfo {
	return &pb.ModelInfo{
		Model: m.Handle, ModelId: m.Spec.ModelID, Version: m.Spec.Version, WeightsBytes: m.Spec.WeightsBytes,
		KvBytesPerToken: m.Spec.KVBytesPerToken, MaxContext: m.Spec.MaxContext, MaxBlocksPerSeq: m.MaxBlocksPerSeq,
		LoadTimeNs: m.Spec.LoadTimeNs, TStepMaxNs: m.TStepMaxNs,
		Latency: &pb.LatencyParams{C0Ns: m.Spec.Latency.C0, C1NsPerToken: m.Spec.Latency.C1, C2NsPerPair: m.Spec.Latency.C2,
			C3NsPerSeq: m.Spec.Latency.C3, C4NsPerCtx: m.Spec.Latency.C4, C5NsPerLora: m.Spec.Latency.C5},
	}
}

// pbLora describes a loaded adapter; models are the loaded models, which name its base release.
func pbLora(l sac.LoraInfo, models []sac.ModelInfo) *pb.LoRAInfo {
	out := &pb.LoRAInfo{Lora: l.Handle, LoraId: l.Spec.LoraID, Version: l.Spec.Version, Model: l.Model,
		WeightsBytes: l.Spec.WeightsBytes, LoadTimeNs: l.Spec.LoadTimeNs}
	for _, m := range models {
		if m.Handle == l.Model {
			out.ModelId, out.ModelVersion = m.Spec.ModelID, m.Spec.Version
		}
	}
	return out
}

func pbLoras(ls []sac.LoraInfo, models []sac.ModelInfo) []*pb.LoRAInfo {
	out := make([]*pb.LoRAInfo, len(ls))
	for i := range ls {
		out[i] = pbLora(ls[i], models)
	}
	return out
}

func pbAvailableLoras(as []dev.AvailableLora) []*pb.LoRAInfo {
	out := make([]*pb.LoRAInfo, len(as))
	for i, a := range as {
		out[i] = &pb.LoRAInfo{LoraId: a.LoraID, Version: a.Version, ModelId: a.ModelID, ModelVersion: a.ModelVersion,
			WeightsBytes: dev.AdapterWeightsBytes, LoadTimeNs: dev.AdapterLoadTimeNs}
	}
	return out
}

func pbModels(ms []sac.ModelInfo) []*pb.ModelInfo {
	out := make([]*pb.ModelInfo, len(ms))
	for i := range ms {
		out[i] = pbModel(ms[i])
	}
	return out
}

func pbState(s int32) pb.DeviceState {
	if s == sac.StateFaulted {
		return pb.DeviceState_DEVICE_STATE_FAULTED
	}
	return pb.DeviceState_DEVICE_STATE_READY
}

// Stats converts a snapshot to the DeviceStats message (also used by the admin service).
func Stats(d *dev.Device, s *dev.Snapshot, now int64) *pb.DeviceStats {
	st := s.Stats
	r := &pb.DeviceStats{
		State: pbState(st.State), Epoch: st.Epoch, KvBlocksTotal: st.KVBlocksTotal, KvBlocksAllocated: st.KVBlocksAllocated,
		SeqsOpen: st.SeqsOpen, StepInFlight: st.StepInFlight, StepsTotal: st.StepsTotal,
		ResetsTotal: st.ResetsTotal, DeviceErrorsTotal: st.DeviceErrorsTotal,
		BusyTotal: st.BusyTotal, TagsTotal: st.TagsTotal, LoadInFlight: st.LoadInFlight, QueuedCalls: d.QueuedCalls(),
		ExportsOpen: s.KV.ExportsOpen, ImportsInFlight: d.ImportsInFlight(), LinkUp: d.LinkUp(),
		ExportsTotal: s.KV.ExportsTotal, ImportsTotal: s.KV.ImportsTotal,
	}
	if s.StepAccept != 0 && now > s.StepAccept {
		r.StepInFlightAgeNs = uint64(now - s.StepAccept)
	}
	if s.LoadAccept != 0 && now > s.LoadAccept {
		r.LoadInFlightAgeNs = uint64(now - s.LoadAccept)
	}
	return r
}

func (s *Server) count(rpc int, t0 int64, code int32) {
	s.d.Count(rpc, code, timing.Now()-t0, 0, 0)
}

// GetDeviceInfo is answered from the snapshot and never waits.
func (s *Server) GetDeviceInfo(ctx context.Context, req *pb.GetDeviceInfoRequest) (*pb.GetDeviceInfoResponse, error) {
	t0 := timing.Now()
	resp := &pb.GetDeviceInfoResponse{InterfaceVersion: &pb.Version{Major: InterfaceMajor, Minor: InterfaceMinor}}
	if !s.d.AllowNonStep() {
		resp.Status = pbStatus(rateLimited)
		s.count(dev.RPCGetDeviceInfo, t0, rateLimited.Code)
		return resp, nil
	}
	if cv := req.GetClientVersion(); cv != nil && (cv.Major != 0 || cv.Minor != 0) {
		if cv.Major != InterfaceMajor || cv.Minor > InterfaceMinor {
			resp.Status = pbStatus(dev.Status{Code: sac.ErrVersion, Reason: sac.ReasonVersion, Index: -1,
				Message: "interface versions do not match"})
			resp.CoreSemantics = sac.Semantics()
			s.count(dev.RPCGetDeviceInfo, t0, sac.ErrVersion)
			return resp, nil
		}
	}
	sn := s.d.Snapshot()
	i := sn.Info
	cfg := s.d.Config()
	resp.Status = &pb.Status{}
	resp.CoreSemantics = sac.Semantics()
	resp.CoreFingerprint = s.p.CoreFP
	resp.DaemonBuild = s.p.Build
	resp.DeviceIndex = i.DeviceIndex
	resp.State = pbState(i.State)
	resp.Epoch = i.Epoch
	resp.HbmBytes = i.HBMBytes
	resp.BlockTokens = i.BlockTokens
	resp.KvBlocksTotal = i.KVBlocksTotal
	resp.KvBlockBytes = i.KVBlockBytes
	resp.TimeScale = i.TimeScale
	resp.Limits = &pb.Limits{MaxBatch: i.MaxBatch, MaxStepTokens: i.MaxStepTokens, MaxOpenSeqs: i.MaxOpenSeqs,
		MaxModels: i.MaxModels, MaxTagLen: s.p.MaxTagLen, MaxTags: i.MaxTags, MaxListItems: i.MaxListItems,
		MaxQueuedCalls: cfg.MaxQueuedCalls, MaxLoras: cfg.Core.MaxLoras, MaxExports: sn.KV.MaxExports, MaxImports: sn.KV.MaxImports,
		MaxExportBlocks: sn.KV.MaxExportBlocks, MaxImportBlocks: sn.KV.MaxImportBlocks}
	if s.d.HasFabric() {
		bw, lat := s.d.LinkParams()
		resp.Link = &pb.LinkInfo{BandwidthBytesPerS: bw, LatencyNs: lat}
	}
	resp.VocabSize = i.VocabSize
	resp.EosToken = i.EOSToken
	resp.VocabFingerprint = i.VocabFingerprint
	resp.Loaded = pbModels(sn.Loaded)
	resp.Available = pbModels(s.p.Available)
	resp.Capabilities = s.p.Capabilities
	resp.LoadedLoras = pbLoras(sn.Loras, sn.Loaded)
	resp.AvailableLoras = pbAvailableLoras(s.p.AvailableLoras)
	s.count(dev.RPCGetDeviceInfo, t0, sac.OK)
	return resp, nil
}

// GetStats is answered from the snapshot and never waits.
func (s *Server) GetStats(ctx context.Context, req *pb.GetStatsRequest) (*pb.GetStatsResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCGetStats, t0, rateLimited.Code)
		return &pb.GetStatsResponse{Status: pbStatus(rateLimited)}, nil
	}
	resp := &pb.GetStatsResponse{Status: &pb.Status{}, Device: Stats(s.d, s.d.Snapshot(), timing.Now())}
	s.count(dev.RPCGetStats, t0, sac.OK)
	return resp, nil
}

// LoadModel loads a model; it blocks for the modelled load time.
func (s *Server) LoadModel(ctx context.Context, req *pb.LoadModelRequest) (*pb.LoadModelResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCLoadModel, t0, rateLimited.Code)
		return &pb.LoadModelResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, ok := s.d.Load(ctx, req.ModelId, req.Version, req.Path)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCLoadModel, t0, r.Status.Code)
	resp := &pb.LoadModelResponse{Status: pbStatus(r.Status)}
	if r.Status.OK() {
		resp.Info = pbModel(r.Info)
		resp.AlreadyLoaded = r.AlreadyLoaded
		resp.KvBlocksTotal = r.KVBlocksTotal
	}
	return resp, nil
}

// LoadLoRA loads an adapter; it blocks for the modelled load time of the adapter.
func (s *Server) LoadLoRA(ctx context.Context, req *pb.LoadLoRARequest) (*pb.LoadLoRAResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCLoadLoRA, t0, rateLimited.Code)
		return &pb.LoadLoRAResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, ok := s.d.LoadLora(ctx, req.Model, req.LoraId, req.Version, req.Path)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCLoadLoRA, t0, r.Status.Code)
	resp := &pb.LoadLoRAResponse{Status: pbStatus(r.Status)}
	if r.Status.OK() {
		resp.Info = pbLora(r.Info, s.d.Snapshot().Loaded)
		resp.AlreadyLoaded = r.AlreadyLoaded
		resp.SlotsFree = r.SlotsFree
	} else if r.Status.Reason == sac.ReasonNoFreeSlot {
		resp.SlotsFree = 0
	}
	return resp, nil
}

// UnloadLoRA frees the slot of an adapter.
func (s *Server) UnloadLoRA(ctx context.Context, req *pb.UnloadLoRARequest) (*pb.UnloadLoRAResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCUnloadLoRA, t0, rateLimited.Code)
		return &pb.UnloadLoRAResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, ok := s.d.UnloadLora(ctx, req.Lora)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCUnloadLoRA, t0, r.Status.Code)
	resp := &pb.UnloadLoRAResponse{Status: pbStatus(r.Status)}
	if r.Status.OK() {
		resp.SlotsFree = r.SlotsFree
	}
	return resp, nil
}

func (s *Server) UnloadModel(ctx context.Context, req *pb.UnloadModelRequest) (*pb.UnloadModelResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCUnloadModel, t0, rateLimited.Code)
		return &pb.UnloadModelResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, ok := s.d.Unload(ctx, req.Model)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCUnloadModel, t0, r.Status.Code)
	return &pb.UnloadModelResponse{Status: pbStatus(r.Status), KvBlocksTotal: r.KVBlocksTotal}, nil
}

func (s *Server) AllocBlocks(ctx context.Context, req *pb.AllocBlocksRequest) (*pb.AllocBlocksResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCAllocBlocks, t0, rateLimited.Code)
		return &pb.AllocBlocksResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, ok := s.d.Alloc(ctx, req.N)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCAllocBlocks, t0, r.Status.Code)
	return &pb.AllocBlocksResponse{Status: pbStatus(r.Status), Block: r.Blocks, BlocksFree: r.BlocksFree, Epoch: r.Epoch}, nil
}

func (s *Server) FreeBlocks(ctx context.Context, req *pb.FreeBlocksRequest) (*pb.FreeBlocksResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCFreeBlocks, t0, rateLimited.Code)
		return &pb.FreeBlocksResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, ok := s.d.Free(ctx, req.Block, req.ExpectEpoch)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCFreeBlocks, t0, r.Status.Code)
	return &pb.FreeBlocksResponse{Status: pbStatus(r.Status), BlocksFree: r.BlocksFree}, nil
}

func (s *Server) OpenSeq(ctx context.Context, req *pb.OpenSeqRequest) (*pb.OpenSeqResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCOpenSeq, t0, rateLimited.Code)
		return &pb.OpenSeqResponse{Status: pbStatus(rateLimited)}, nil
	}
	specs := make([]sac.SeqSpec, len(req.Spec))
	for i, sp := range req.Spec {
		specs[i] = sac.SeqSpec{Tag: sp.GetRequestTag(), Model: sp.GetModel(), Lora: sp.GetLora(),
			Temperature: sp.GetSampling().GetTemperature(), TopP: sp.GetSampling().GetTopP(), Seed: sp.GetSampling().GetSeed()}
	}
	r, ok := s.d.OpenSeq(ctx, specs)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCOpenSeq, t0, r.Status.Code)
	return &pb.OpenSeqResponse{Status: pbStatus(r.Status), Seq: r.Seqs, Epoch: r.Epoch}, nil
}

func (s *Server) CloseSeq(ctx context.Context, req *pb.CloseSeqRequest) (*pb.CloseSeqResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCCloseSeq, t0, rateLimited.Code)
		return &pb.CloseSeqResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, ok := s.d.CloseSeq(ctx, req.Seq)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCCloseSeq, t0, r.Status.Code)
	return &pb.CloseSeqResponse{Status: pbStatus(r.Status), Closed: r.Closed, Unknown: r.Unknown}, nil
}

// Step runs one batched forward pass and holds the reply until the end of its modelled time.
func (s *Server) Step(ctx context.Context, req *pb.StepRequest) (*pb.StepResponse, error) {
	t0 := timing.Now()
	in := &sac.StepIn{Seq: req.Seq, Flags: req.Flags, Pos: req.Pos, NIn: req.NIn, Keep: req.Keep, NAppend: req.NAppend,
		InTokens: req.InTokens, AppendBlocks: req.AppendBlocks}
	r, ok := s.d.Step(ctx, in)
	if !ok {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCStep, t0, r.Status.Code)
	resp := &pb.StepResponse{Status: pbStatus(r.Status)}
	if r.Status.OK() {
		resp.Token = r.Token
		resp.StepId = r.StepID
		resp.TStepNs = r.TStepNs
		resp.Epoch = r.Epoch
	}
	return resp, nil
}

// ExportKV makes an export of blocks of an open sequence; like FreeBlocks it waits behind the operation in flight and takes no
// device time.
func (s *Server) ExportKV(ctx context.Context, req *pb.ExportKVRequest) (*pb.ExportKVResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCExportKV, t0, rateLimited.Code)
		return &pb.ExportKVResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, applied := s.d.Export(ctx, req.Seq, req.Block)
	if !applied {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCExportKV, t0, r.Status.Code)
	resp := &pb.ExportKVResponse{Status: pbStatus(r.Status)}
	if r.Status.OK() {
		resp.Export, resp.ExportId, resp.Blocks, resp.Bytes, resp.Epoch, resp.ExportsOpen = r.Handle, r.ExportID, r.Blocks, r.Bytes, r.Epoch, r.ExportsOpen
	}
	return resp, nil
}

// ImportKV moves the blocks of an export into blocks of this device. It waits for the links and for the end of the Step in flight
// (when the transfer ends meanwhile), not for the queue of the device.
func (s *Server) ImportKV(ctx context.Context, req *pb.ImportKVRequest) (*pb.ImportKVResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCImportKV, t0, rateLimited.Code)
		return &pb.ImportKVResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, applied := s.d.Import(ctx, req.Seq, req.Export, req.Block, req.Release)
	if !applied {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCImportKV, t0, r.Status.Code)
	resp := &pb.ImportKVResponse{Status: pbStatus(r.Status)}
	if r.Status.OK() {
		resp.TXferNs, resp.Bytes, resp.Epoch, resp.Released = r.TXferNs, r.Bytes, r.Epoch, r.Released
	}
	return resp, nil
}

// ReleaseExport releases exports; tolerant, and it waits behind the operation in flight like FreeBlocks.
func (s *Server) ReleaseExport(ctx context.Context, req *pb.ReleaseExportRequest) (*pb.ReleaseExportResponse, error) {
	t0 := timing.Now()
	if !s.d.AllowNonStep() {
		s.count(dev.RPCReleaseExport, t0, rateLimited.Code)
		return &pb.ReleaseExportResponse{Status: pbStatus(rateLimited)}, nil
	}
	r, applied := s.d.ReleaseExport(ctx, req.ExportId, req.Export)
	if !applied {
		return nil, ctxErr(ctx)
	}
	s.count(dev.RPCReleaseExport, t0, r.Status.Code)
	resp := &pb.ReleaseExportResponse{Status: pbStatus(r.Status)}
	if r.Status.OK() {
		resp.Released, resp.Unknown, resp.NotReached, resp.ExportsOpen = r.Released, r.Unknown, r.NotReached, r.ExportsOpen
	}
	return resp, nil
}

// Reset recovers the device; it never waits.
func (s *Server) Reset(ctx context.Context, req *pb.ResetRequest) (*pb.ResetResponse, error) {
	t0 := timing.Now()
	r := s.d.Reset()
	s.count(dev.RPCReset, t0, r.Status.Code)
	resp := &pb.ResetResponse{Status: pbStatus(r.Status)}
	if r.Status.OK() {
		resp.Epoch = r.Epoch
		resp.KvBlocksTotal = r.KVBlocksTotal
		resp.Loaded = pbModels(r.Loaded)
	}
	return resp, nil
}
