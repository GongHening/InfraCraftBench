// Package admin implements the grader-side gRPC service simaccel.admin.v0.SimAccelAdmin (interfaces/simaccel_admin.proto).
package admin

import (
	"context"
	"os"
	"runtime"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"infracraftbench/simaccel/daemon/internal/buildinfo"
	"infracraftbench/simaccel/daemon/internal/dev"
	"infracraftbench/simaccel/daemon/internal/envcheck"
	"infracraftbench/simaccel/daemon/internal/eventlog"
	pbadmin "infracraftbench/simaccel/daemon/internal/pb/admin"
	pb "infracraftbench/simaccel/daemon/internal/pb/v0"
	"infracraftbench/simaccel/daemon/internal/proof"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/server"
	"infracraftbench/simaccel/daemon/internal/timing"
)

// Params are the facts of the daemon process that the service reports.
type Params struct {
	Dev            *dev.Device
	Log            *eventlog.Writer
	Build          string
	PublicSocket   string
	AdminSocket    string
	LogDir         string
	RunSalt        bool
	Proof          proof.Result
	StartedNs      int64
	NoWait         bool
	Cpuset         string
	MaxNonStepRate uint32
	TimingThread   string // "handler" or "dedicated"
	GCPercent      int32
	GCLimit        uint64
	Epoch0, Seq0   uint64
	CoreFP         uint64
	VocabFP        uint64
	// Calibrate runs the calibration of the digest work; nil: not available.
	Calibrate func() *pbadmin.Calibration
	// EnvSamples is the default number of samples per timer-check target.
	EnvSamples int
	// ConfigWarnings are the settings that a graded run should not have (GetAdminInfo.config_warnings), and LateWarnings the ones
	// that the daemon finds while it runs (nil: none); they are listed together.
	ConfigWarnings []string
	LateWarnings   func() []string
	// MaxConnections is the cap on connections to the public socket.
	MaxConnections uint32
	// Interface 0.2: the adapter slots, the view of the node's data volume (the node's path), the number of release manifests the
	// device was given, and the CPUs of the helper process that checks the weights.
	LoraSlots        uint32
	NodeData         string
	WeightsManifests uint32
	VerifyCpuset     string
	// Interface 0.3: the fabric of the deployment and the name of the device on it ("" without one), and the water mark of the log
	// directory (--event-min-free-bytes).
	FabricSocket      string
	DeviceUID         string
	EventMinFreeBytes uint64
}

// Server is the admin service.
type Server struct {
	pbadmin.UnimplementedSimAccelAdminServer
	p Params

	envMu  sync.Mutex
	env    *pbadmin.EnvFingerprint
	envRun sync.Mutex // one run of the checks at a time: they are timings
}

// New creates the service.
func New(p Params) *Server {
	if p.EnvSamples == 0 {
		p.EnvSamples = 60
	}
	return &Server{p: p}
}

var ok0 = &pb.Status{}

func bad(msg string) *pb.Status {
	return &pb.Status{Code: pb.Code_INVALID_ARGUMENT, Message: msg}
}

// GetAdminInfo reports the identity and start-up facts.
func (s *Server) GetAdminInfo(ctx context.Context, req *pbadmin.GetAdminInfoRequest) (*pbadmin.GetAdminInfoResponse, error) {
	sk := pbadmin.SaltKind_SALT_KIND_DEV
	if s.p.RunSalt {
		sk = pbadmin.SaltKind_SALT_KIND_RUN
	}
	pr := s.p.Proof
	cfg := s.p.Dev.Config()
	refusal := s.p.Dev.FabricRefusal()
	return &pbadmin.GetAdminInfoResponse{
		Status: ok0, DaemonBuild: s.p.Build, Pid: uint32(os.Getpid()), DeviceIndex: cfg.Core.DeviceIndex, SaltKind: sk,
		NowNs: uint64(timing.Now()), StartedNs: uint64(s.p.StartedNs), CoreSemantics: sac.Semantics(),
		CoreFingerprint: s.p.CoreFP, VocabFingerprint: s.p.VocabFP,
		StartupProof: &pbadmin.StartupProof{Passed: pr.Passed, CanaryDigest: pr.Digest, CanaryDigestDev: pr.DigestDev,
			ExpectationSupplied: pr.ExpectationSupplied, ExpectationMatched: pr.ExpectationMatched,
			DiffersFromDev: pr.DiffersFromDev, PathsAgree: pr.PathsAgree, Tokens: uint32(pr.Tokens),
			TDoneNs: uint64(pr.TDoneNs), Detail: pr.Detail},
		PublicSocket: s.p.PublicSocket, AdminSocket: s.p.AdminSocket, LogDir: s.p.LogDir, TimeScale: cfg.Core.TimeScale,
		NoWait: s.p.NoWait, Cpuset: s.p.Cpuset, MaxQueuedCalls: cfg.MaxQueuedCalls, MaxNonstepRate: s.p.MaxNonStepRate,
		Epoch0: s.p.Epoch0, Seq0: s.p.Seq0,
		TimingThread: s.p.TimingThread, Gomaxprocs: uint32(runtime.GOMAXPROCS(0)), GcPercent: s.p.GCPercent, GcLimitBytes: s.p.GCLimit,
		ConfigWarnings: s.configWarnings(), MaxConnections: s.p.MaxConnections,
		LoraSlots: s.p.LoraSlots, NodeData: s.p.NodeData, WeightsManifests: s.p.WeightsManifests, VerifyCpuset: s.p.VerifyCpuset,
		FabricSocket: s.p.FabricSocket, DeviceUid: s.p.DeviceUID, FabricAttached: s.p.Dev.FabricAttached(),
		FabricRefused: refusal != "", FabricRefusal: refusal,
		EventMinFreeBytes: s.p.EventMinFreeBytes,
	}, nil
}

// configWarnings are the warnings of the start-up and those found since.
func (s *Server) configWarnings() []string {
	out := append([]string(nil), s.p.ConfigWarnings...)
	if s.p.LateWarnings != nil {
		out = append(out, s.p.LateWarnings()...)
	}
	return out
}

func pbFault(f dev.Fault) *pbadmin.Fault {
	return &pbadmin.Fault{Id: f.ID, Kind: pbadmin.FaultKind(f.Kind), Factor: f.Factor, StartNs: f.StartNs, EndNs: f.EndNs,
		Label: f.Label, Phase: pbadmin.FaultPhase(f.Phase), AppliedNs: f.AppliedNs, EndedNs: f.EndedNs,
		EndedBy: pbadmin.FaultEnd(f.EndedBy), FirstEffectNs: f.FirstEffectNs, Effects: f.Effects}
}

// Inject injects a fault.
func (s *Server) Inject(ctx context.Context, req *pbadmin.InjectRequest) (*pbadmin.InjectResponse, error) {
	f, first, err := s.p.Dev.Inject(dev.InjectRequest{Kind: dev.FaultKind(req.Kind), Factor: req.Factor, StartNs: req.StartNs,
		EndNs: req.EndNs, Label: req.Label})
	if err != nil {
		return &pbadmin.InjectResponse{Status: bad(err.Error())}, nil
	}
	if req.WaitEffectMs > 0 && first != nil && f.Phase == dev.PhaseActive {
		t := time.NewTimer(time.Duration(req.WaitEffectMs) * time.Millisecond)
		select {
		case <-first:
		case <-t.C:
		case <-ctx.Done():
		}
		t.Stop()
		if g, found := s.p.Dev.FaultByID(f.ID); found {
			f = g
		}
	}
	return &pbadmin.InjectResponse{Status: ok0, Fault: pbFault(f)}, nil
}

// LinkFault is Inject for the link: DOWN is LINK_DOWN; DEGRADE is a reserved name and is refused.
func (s *Server) LinkFault(ctx context.Context, req *pbadmin.LinkFaultRequest) (*pbadmin.LinkFaultResponse, error) {
	switch req.Kind {
	case pbadmin.LinkFaultKind_LINK_FAULT_DOWN:
	case pbadmin.LinkFaultKind_LINK_FAULT_DEGRADE:
		return &pbadmin.LinkFaultResponse{Status: &pb.Status{Code: pb.Code_UNSUPPORTED, Reason: pb.Reason_REASON_FEATURE,
			Message: "LINK_DEGRADE is a reserved name: this version has only LINK_DOWN"}}, nil
	default:
		return &pbadmin.LinkFaultResponse{Status: bad("kind is DOWN")}, nil
	}
	r, err := s.Inject(ctx, &pbadmin.InjectRequest{Kind: pbadmin.FaultKind_FAULT_LINK_DOWN, Factor: req.Factor, StartNs: req.StartNs,
		EndNs: req.EndNs, Label: req.Label, WaitEffectMs: req.WaitEffectMs})
	if err != nil {
		return nil, err
	}
	return &pbadmin.LinkFaultResponse{Status: r.Status, Fault: r.Fault}, nil
}

// ClearLinkFault ends the link faults early (id 0: every one) and leaves the other faults alone.
func (s *Server) ClearLinkFault(ctx context.Context, req *pbadmin.ClearLinkFaultRequest) (*pbadmin.ClearLinkFaultResponse, error) {
	var out []*pbadmin.Fault
	for _, f := range s.p.Dev.ClearFaultsOf(req.Id, dev.FaultLinkDown, dev.FaultLinkDegrade) {
		out = append(out, pbFault(f))
	}
	return &pbadmin.ClearLinkFaultResponse{Status: ok0, Cleared: out}, nil
}

// ListExports lists the open exports of the device, oldest first.
func (s *Server) ListExports(ctx context.Context, req *pbadmin.ListExportsRequest) (*pbadmin.ListExportsResponse, error) {
	list, open, epoch := s.p.Dev.Exports(int(req.Limit))
	r := &pbadmin.ListExportsResponse{Status: ok0, ExportsOpen: open, Epoch: epoch, NowNs: uint64(timing.Now())}
	for _, e := range list {
		r.Export = append(r.Export, &pbadmin.ExportInfo{ExportId: e.ExportID, Handle: e.Handle, Tag: e.Tag, TagId: e.TagID, Seq: e.Seq,
			ModelReleaseId: e.ModelRelease, LoraReleaseId: e.LoraRelease, Blocks: e.Blocks, Bytes: e.Bytes, Epoch: e.Epoch,
			TCreatedNs: uint64(e.TCreatedNs)})
	}
	return r, nil
}

// ClearFault ends faults early.
func (s *Server) ClearFault(ctx context.Context, req *pbadmin.ClearFaultRequest) (*pbadmin.ClearFaultResponse, error) {
	var out []*pbadmin.Fault
	for _, f := range s.p.Dev.ClearFault(req.Id) {
		out = append(out, pbFault(f))
	}
	return &pbadmin.ClearFaultResponse{Status: ok0, Cleared: out}, nil
}

// ListFaults lists the faults.
func (s *Server) ListFaults(ctx context.Context, req *pbadmin.ListFaultsRequest) (*pbadmin.ListFaultsResponse, error) {
	var out []*pbadmin.Fault
	for _, f := range s.p.Dev.Faults(req.IncludeEnded) {
		out = append(out, pbFault(f))
	}
	return &pbadmin.ListFaultsResponse{Status: ok0, Fault: out, NowNs: uint64(timing.Now())}, nil
}

func processCPU() (ns uint64, threads uint32) {
	var ru unix.Rusage
	if unix.Getrusage(unix.RUSAGE_SELF, &ru) == nil {
		ns = uint64(ru.Utime.Nano() + ru.Stime.Nano())
	}
	if ents, err := os.ReadDir("/proc/self/task"); err == nil {
		threads = uint32(len(ents))
	}
	return
}

// GetAdminStats reports the counters and gauges, read fresh.
func (s *Server) GetAdminStats(ctx context.Context, req *pbadmin.GetAdminStatsRequest) (*pbadmin.GetAdminStatsResponse, error) {
	d := s.p.Dev
	// a fresh read needs the lock; take a snapshot of the core under it
	snap := d.FreshSnapshot()
	r := &pbadmin.GetAdminStatsResponse{Status: ok0, Device: server.Stats(d, snap, timing.Now())}
	for i := 0; i < dev.NumRPC; i++ {
		calls, errs, cpu, wall, lw := d.RPCCounters(i)
		r.Rpc = append(r.Rpc, &pbadmin.RpcCounter{Rpc: dev.RPCNames[i], Calls: calls, Errors: errs, CpuNs: cpu, WallNs: wall, LockWaitNs: lw})
	}
	c := &d.Ctr
	r.MaxTagsHits, r.MaxTagsFirstHitNs, r.MaxTagsLastHitNs = c.MaxTagsHits.Load(), c.MaxTagsFirstHit.Load(), c.MaxTagsLastHit.Load()
	r.QueueFullTotal, r.RateLimitedTotal = c.QueueFull.Load(), c.RateLimited.Load()
	r.QueueDepthMax = c.QueueDepthMax.Load()
	r.QueuedDroppedTotal, r.QueuedAbortedTotal = c.QueuedDropped.Load(), c.QueuedAborted.Load()
	r.OpsAbortedReset, r.OpsAbortedFault = c.OpsAbortedReset.Load(), c.OpsAbortedFault.Load()
	r.ProcessCpuNs, r.Threads = processCPU()
	n, slow := d.FaultsActive()
	r.FaultsActive, r.SlowFactor = uint32(n), slow
	r.StepsLateOver_1Ms, r.StepsCompleted = c.StepsLateOver1ms.Load(), c.StepsCompleted.Load()
	r.ModelFilesRejectedTotal = c.ModelFilesRejected.Load()
	r.BadWeightsTotal, r.LoadsLateTotal, r.WeightsChecksTotal = c.BadWeights.Load(), c.LoadsLate.Load(), c.WeightsChecks.Load()
	r.ExportsReleasedTotal, r.ExportsDroppedTotal = c.ExportsReleased.Load(), c.ExportsDropped.Load()
	r.ImportsFailedTotal, r.ImportsCancelledTotal = c.ImportsFailed.Load(), c.ImportsCancelled.Load()
	r.ImportBytesTotal, r.XferNsTotal = c.ImportBytes.Load(), c.XferNs.Load()
	return r, nil
}

func pbTag(name string, t sac.TagStats, kv sac.TagKVStats) *pbadmin.TagStats {
	return &pbadmin.TagStats{Tag: name, TagId: t.TagID, TagClass: pbadmin.TagClass(t.Class), Known: t.Known,
		PrefillTokens: t.PrefillTokens, DecodeTokens: t.DecodeTokens, TokensProduced: t.TokensProduced, DeviceNs: t.DeviceNs,
		Steps: t.Steps, SeqsOpen: t.SeqsOpen, TableBlocks: t.TableBlocks,
		KvExportBlocks: kv.ExportBlocks, KvImportBlocks: kv.ImportBlocks, KvImportBytes: kv.ImportBytes, KvXferNs: kv.XferNs}
}

// ListTagStats pages through the accounting of all tags.
func (s *Server) ListTagStats(ctx context.Context, req *pbadmin.ListTagStatsRequest) (*pbadmin.ListTagStatsResponse, error) {
	limit := req.Limit
	if limit == 0 {
		limit = 1000
	}
	if limit > 10000 {
		limit = 10000
	}
	tags, total := s.p.Dev.TagPage(req.FirstTagId, limit)
	r := &pbadmin.ListTagStatsResponse{Status: ok0, TagsTotal: total, NextTagId: req.FirstTagId}
	for _, t := range tags {
		r.Tag = append(r.Tag, pbTag(t.Name, t.Stats, t.KV))
		r.NextTagId = t.Stats.TagID + 1
	}
	if r.NextTagId > total {
		r.NextTagId = total
	}
	return r, nil
}

// GetTagStats reads the accounting of named tags.
func (s *Server) GetTagStats(ctx context.Context, req *pbadmin.GetTagStatsRequest) (*pbadmin.GetTagStatsResponse, error) {
	if len(req.Tag) > 10000 {
		return &pbadmin.GetTagStatsResponse{Status: bad("at most 10000 tags per call")}, nil
	}
	r := &pbadmin.GetTagStatsResponse{Status: ok0}
	for _, t := range s.p.Dev.TagsByName(req.Tag) {
		r.Tag = append(r.Tag, pbTag(t.Name, t.Stats, t.KV))
	}
	return r, nil
}

func pbFiles(fs []eventlog.File) []*pbadmin.LogFile {
	var out []*pbadmin.LogFile
	for _, f := range fs {
		out = append(out, &pbadmin.LogFile{Name: f.Name, Kind: pbadmin.LogKind(f.Kind), FileSeq: f.Seq, Bytes: f.Bytes,
			Records: f.Records, Sealed: f.Sealed, FirstStepId: f.FirstStepID, LastStepId: f.LastStepID,
			TFirstNs: f.TFirstNs, TLastNs: f.TLastNs, Incarnation: f.Incarnation})
	}
	return out
}

// GetLogStatus reports the state of the logs.
func (s *Server) GetLogStatus(ctx context.Context, req *pbadmin.GetLogStatusRequest) (*pbadmin.GetLogStatusResponse, error) {
	st := s.p.Log.Status()
	return &pbadmin.GetLogStatusResponse{Status: ok0, Dir: st.Dir, File: pbFiles(st.Files), TokensQueuedTotal: st.TokensQueued,
		TokensWrittenTotal: st.TokensWritten, StepsQueuedTotal: st.StepsQueued, StepsWrittenTotal: st.StepsWritten,
		PendingBatches: st.Pending, WriteErrors: st.WriteErrors, BytesWrittenTotal: st.BytesWritten, Incarnation: st.Incarnation,
		EntriesQueuedTotal: st.EntriesQueued, EntriesWrittenTotal: st.EntriesWritten, SeqsQueuedTotal: st.SeqsQueued,
		SeqsWrittenTotal: st.SeqsWritten, Healthy: st.Healthy, UnhealthySinceNs: uint64(max(0, st.UnhealthySince)),
		UnhealthyTotalNs: st.UnhealthyNs, UnhealthyEpisodes: st.Episodes, RecordsDroppedTotal: st.Dropped, FreeBytes: st.FreeBytes,
		MinFreeBytes: st.MinFreeBytes, LowSpace: st.LowSpace, FreeBytesKnown: st.FreeKnown, FirstDroppedNs: st.FirstDroppedNs,
		LastDroppedNs: st.LastDroppedNs, Recovered: pbSpans(st.Recovered)}, nil
}

func pbSpans(spans []eventlog.Span) []*pbadmin.TimeSpan {
	var out []*pbadmin.TimeSpan
	for _, sp := range spans {
		out = append(out, &pbadmin.TimeSpan{StartNs: sp.StartNs, EndNs: sp.EndNs})
	}
	return out
}

// RotateLogs seals the files being written.
func (s *Server) RotateLogs(ctx context.Context, req *pbadmin.RotateLogsRequest) (*pbadmin.RotateLogsResponse, error) {
	return &pbadmin.RotateLogsResponse{Status: ok0, Sealed: pbFiles(s.p.Log.Rotate())}, nil
}

// ReleaseLogFiles deletes sealed files the grader has taken.
func (s *Server) ReleaseLogFiles(ctx context.Context, req *pbadmin.ReleaseLogFilesRequest) (*pbadmin.ReleaseLogFilesResponse, error) {
	n, ign := s.p.Log.Release(req.Name)
	return &pbadmin.ReleaseLogFilesResponse{Status: ok0, Released: uint32(n), Ignored: ign}, nil
}

// GetRecentSteps returns the last step records.
func (s *Server) GetRecentSteps(ctx context.Context, req *pbadmin.GetRecentStepsRequest) (*pbadmin.GetRecentStepsResponse, error) {
	limit := int(req.Limit)
	if limit == 0 {
		limit = 1000
	}
	recs, trunc := s.p.Log.Recent(req.AfterStepId, limit)
	r := &pbadmin.GetRecentStepsResponse{Status: ok0, Truncated: trunc}
	for _, x := range recs {
		r.Step = append(r.Step, &pbadmin.StepRecord{StepId: x.StepID, Epoch: x.Epoch, TAcceptNs: x.TAcceptNs, TWakeNs: x.TWakeNs,
			TReleaseNs: x.TReleaseNs, TStepModelNs: x.TStepModelNs, ChargedNs: x.ChargedNs, LateNs: x.LateNs,
			WakeLateNs: x.WakeLateNs, ComputeNs: x.ComputeNs, LockWaitNs: x.LockWaitNs, RpcCpuNs: x.RPCCPUNs, SpinCpuNs: x.SpinCPUNs,
			DigestBlocksHit: x.DigestBlocksHit, DigestBlocksComputed: x.DigestBlocksComputed, DigestSlotsHashed: x.DigestSlotsHashed,
			NEntries: x.NEntries, NSampled: x.NSampled, TablesBuilt: x.TablesBuilt, Flags: x.Flags, QueueWaitNs: x.QueueWaitNs})
	}
	return r, nil
}

func pbLoaded(r dev.LoadedRec) *pbadmin.LoadedItem {
	kind := pbadmin.LoadedKind_LOADED_MODEL
	if r.Kind == dev.KindAdapter {
		kind = pbadmin.LoadedKind_LOADED_ADAPTER
	}
	return &pbadmin.LoadedItem{Kind: kind, State: pbadmin.LoadedState(r.State), Release: r.Release, Name: r.Name, Version: r.Version,
		BaseRelease: r.Base, Handle: r.Handle, ReleaseId: r.ReleaseID, TLoadStartNs: uint64(r.TLoadStart), TLoadEndNs: uint64(r.TLoadEnd),
		TUnloadNs: uint64(r.TUnload), ModelledLoadNs: r.ModelledNs, LoadLateNs: r.LateNs, UnloadedBy: pbadmin.UnloadCause(r.UnloadedBy),
		Failure: r.Failure, Epoch: r.Epoch}
}

// ListLoaded lists the models and adapters that are loading or loaded and, on request, the history of loads and unloads.
func (s *Server) ListLoaded(ctx context.Context, req *pbadmin.ListLoadedRequest) (*pbadmin.ListLoadedResponse, error) {
	items, trunc := s.p.Dev.ListLoaded(req.IncludeUnloaded)
	r := &pbadmin.ListLoadedResponse{Status: ok0, NowNs: uint64(timing.Now()), Epoch: s.p.Dev.Snapshot().Info.Epoch, Truncated: trunc}
	for _, it := range items {
		r.Item = append(r.Item, pbLoaded(it))
	}
	return r, nil
}

// Wipe resets the device and unloads every adapter and every model.
func (s *Server) Wipe(ctx context.Context, req *pbadmin.WipeRequest) (*pbadmin.WipeResponse, error) {
	w := s.p.Dev.Wipe()
	r := &pbadmin.WipeResponse{Status: ok0, Epoch: w.Epoch, TNs: uint64(w.TNs)}
	if !w.Status.OK() {
		r.Status = &pb.Status{Code: pb.Code(w.Status.Code), Reason: pb.Reason(w.Status.Reason), Message: w.Status.Message}
	}
	for _, it := range w.Unloaded {
		r.Unloaded = append(r.Unloaded, pbLoaded(it))
	}
	return r, nil
}

// RunEnvChecks runs the environment checks and stores the result.
func (s *Server) RunEnvChecks(samples int) *pbadmin.EnvFingerprint {
	s.envRun.Lock()
	defer s.envRun.Unlock()
	if samples <= 0 {
		samples = s.p.EnvSamples
	}
	h := envcheck.ReadHost()
	env := &pbadmin.EnvFingerprint{
		CpuModel: h.CPUModel, CpusOnline: h.CPUsOnline, CpuAffinity: h.Affinity, CpuFlags: h.CPUFlags, Microcode: h.Microcode,
		Kernel: h.Kernel, Hypervisor: h.Hypervisor, Smt: h.SMT, CpuGovernor: h.Governor, CpuFreqKhz: h.FreqKHz,
		GoVersion: goVersion(), CCompiler: buildinfo.CC, CoreFlags: buildinfo.CoreFlags, CoreSemantics: sac.Semantics(),
		CoreFingerprint: s.p.CoreFP, VocabFingerprint: s.p.VocabFP,
	}
	if samples > 0 {
		tr := envcheck.TimerCheck(samples, []int64{100_000, 1_000_000, 2_000_000, 10_000_000})
		t := &pbadmin.TimerCheck{TimerSlackNs: tr.SlackNs, SpinCpuFraction: tr.SpinCPUFraction}
		for _, r := range tr.Rows {
			t.Row = append(t.Row, &pbadmin.TimerCheckRow{TargetNs: uint64(r.TargetNs), Samples: uint32(r.Samples), LateP50Ns: r.P50,
				LateP99Ns: r.P99, LateP999Ns: r.P999, LateMaxNs: r.Max, PlainLateP50Ns: r.PlainP50, PlainLateP99Ns: r.PlainP99,
				PlainLateMaxNs: r.PlainMax})
		}
		env.Timer = t
	}
	if s.p.PublicSocket != "" {
		if _, err := os.Stat(s.p.PublicSocket); err == nil {
			if rt, err := envcheck.RoundTrip(s.p.PublicSocket, 200); err == nil {
				env.RoundTrip = &pbadmin.RoundTripCheck{Samples: uint32(rt.Samples), P50Ns: rt.P50, P99Ns: rt.P99, MaxNs: rt.Max}
			}
		}
	}
	if s.p.Calibrate != nil && samples > 0 {
		env.Calibration = s.p.Calibrate()
	}
	env.TChecksNs = uint64(timing.Now())
	s.envMu.Lock()
	s.env = env
	s.envMu.Unlock()
	return env
}

// SetEnv stores the result of the checks that ran at start-up.
func (s *Server) SetEnv(e *pbadmin.EnvFingerprint) {
	s.envMu.Lock()
	s.env = e
	s.envMu.Unlock()
}

// GetEnvFingerprint returns the environment fingerprint; rerun_checks measures again.
func (s *Server) GetEnvFingerprint(ctx context.Context, req *pbadmin.GetEnvFingerprintRequest) (*pbadmin.GetEnvFingerprintResponse, error) {
	s.envMu.Lock()
	cur := s.env
	s.envMu.Unlock()
	if cur == nil || req.RerunChecks {
		cur = s.RunEnvChecks(int(req.Samples))
	}
	return &pbadmin.GetEnvFingerprintResponse{Status: ok0, Env: cur}, nil
}

// UpdateRoundTrip measures the round trip of an empty call on the public socket and stores it in the environment
// fingerprint (the start-up checks run before the socket exists).
func (s *Server) UpdateRoundTrip() {
	rt, err := envcheck.RoundTrip(s.p.PublicSocket, 200)
	if err != nil {
		return
	}
	s.envMu.Lock()
	if s.env != nil {
		s.env.RoundTrip = &pbadmin.RoundTripCheck{Samples: uint32(rt.Samples), P50Ns: rt.P50, P99Ns: rt.P99, MaxNs: rt.Max}
	}
	s.envMu.Unlock()
}
