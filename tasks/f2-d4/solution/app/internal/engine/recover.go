// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package engine

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"f2ref/internal/device"
	pb "f2ref/internal/pb"
)

// startup is the start-up sequence, run once by the engine goroutine after the HTTP listeners are up:
// GetDeviceInfo (the handshake; the socket may not be there yet), Reset, the model (LoadModel when it is not loaded; the call
// blocks for the load time), and the parameters of the device. Only then does the engine accept jobs.
func (e *Engine) startup() bool {
	info, ok := e.handshake()
	if !ok {
		return false
	}
	if v := info.GetInterfaceVersion(); v.GetMajor() != 0 {
		return e.fatal("the device speaks another major interface version", "major", v.GetMajor())
	}
	if info.GetCoreSemantics() != "simaccel-core/v0" {
		return e.fatal("the device computes another function", "core_semantics", info.GetCoreSemantics())
	}
	if info.GetVocabFingerprint() != e.cfg.VocabFingerprint {
		// the prompts would be wrong: better a failed deployment than wrong answers
		return e.fatal("the device has another vocabulary", "device", fmt.Sprintf("%016x", info.GetVocabFingerprint()),
			"tokenizer", fmt.Sprintf("%016x", e.cfg.VocabFingerprint))
	}
	if !e.bringUp() {
		return false
	}
	e.started.Store(true)
	e.loaded.Store(true)
	e.publishHeld()
	e.log.Info("engine started", "model", e.cfg.ModelID, "kv_blocks_total", e.kvTotal, "block_tokens", e.blockTokens,
		"context_limit", e.ContextLimit(), "reserve_cap", e.reserveCap)
	return true
}

// fatal logs the reason, ends the process (Config.Exit) and tells the caller to stop.
func (e *Engine) fatal(msg string, args ...any) bool {
	e.log.Error(msg, args...)
	e.cfg.Exit(1)
	e.rootCancel() // a test double of Exit returns: everything unwinds
	return false
}

// handshake calls GetDeviceInfo until it answers (the socket may not be there yet, or the daemon is still starting) for at most
// startupWait.
func (e *Engine) handshake() (*pb.GetDeviceInfoResponse, bool) {
	deadline := time.Now().Add(e.startupWait)
	for tries := 0; ; tries++ {
		if e.aborted() {
			return nil, false
		}
		ctx, cancel := e.callCtx(infoTimeout)
		info, err := e.dev.GetDeviceInfo(ctx)
		cancel()
		if err == nil {
			return info, true
		}
		if device.Code(err) == pb.Code_VERSION_MISMATCH {
			return nil, e.fatal("the device refuses this client", "err", err)
		}
		if time.Now().After(deadline) {
			return nil, e.fatal("the device does not answer", "err", err)
		}
		if tries == 0 {
			e.log.Info("waiting for the device", "err", err)
		}
		if !e.sleep(e.startupRetry) {
			return nil, false
		}
	}
}

// bringUp puts the device in a known state and reads its parameters: Reset (repeated until it answers), GetDeviceInfo (the state
// must be READY), the model (LoadModel when it is not loaded: a Reset keeps it today, but that is not promised), GetDeviceInfo
// again. A failure of any step starts again at Reset. It returns false only when the engine was aborted.
func (e *Engine) bringUp() bool {
	for {
		if e.aborted() {
			return false
		}
		ctx, cancel := e.callCtx(infoTimeout)
		_, err := e.dev.Reset(ctx) // a Reset can fail only in the transport: ask again until it answers
		cancel()
		if err != nil {
			e.log.Warn("Reset failed", "err", err)
			if !e.sleep(50 * time.Millisecond) {
				return false
			}
			continue
		}
		info, err := e.readInfo()
		if err == nil && info.GetState() != pb.DeviceState_DEVICE_STATE_READY {
			err = fmt.Errorf("the device is in state %v after Reset", info.GetState())
		}
		if err == nil && e.loadedModel(info) == nil {
			err = e.loadModel(info)
			if err == nil {
				info, err = e.readInfo()
			}
		}
		if err == nil {
			if m := e.loadedModel(info); m != nil {
				return e.adopt(info, m)
			}
			err = errors.New("the model is not loaded after LoadModel")
		}
		e.log.Warn("bringing the device up failed; trying again from Reset", "err", err)
		if !e.sleep(50 * time.Millisecond) {
			return false
		}
	}
}

func (e *Engine) readInfo() (*pb.GetDeviceInfoResponse, error) {
	ctx, cancel := e.callCtx(infoTimeout)
	defer cancel()
	return e.dev.GetDeviceInfo(ctx)
}

// loadedModel returns the served model if the device has it loaded.
func (e *Engine) loadedModel(info *pb.GetDeviceInfoResponse) *pb.ModelInfo {
	for _, m := range info.GetLoaded() {
		if m.GetModelId()+"-"+m.GetVersion() == e.cfg.ModelID {
			return m
		}
	}
	return nil
}

// loadModel loads the served model. A model the device does not offer is a configuration error (fatal).
func (e *Engine) loadModel(info *pb.GetDeviceInfoResponse) error {
	var av *pb.ModelInfo
	for _, m := range info.GetAvailable() {
		if m.GetModelId()+"-"+m.GetVersion() == e.cfg.ModelID {
			av = m
		}
	}
	if av == nil {
		e.fatal("the device does not offer the served model", "model", e.cfg.ModelID)
		return errors.New("the device does not offer the served model")
	}
	scale := info.GetTimeScale()
	if scale <= 0 {
		scale = 1
	}
	timeout := 2*time.Duration(float64(av.GetLoadTimeNs())*scale) + 30*time.Second
	e.log.Info("loading the model", "model", e.cfg.ModelID, "timeout", timeout)
	ctx, cancel := e.callCtx(timeout)
	defer cancel()
	_, err := e.dev.LoadModel(ctx, av.GetModelId(), av.GetVersion(), e.cfg.ModelPath)
	return err
}

// adopt takes the parameters of the device from its description: after the start-up and after every recovery.
func (e *Engine) adopt(info *pb.GetDeviceInfoResponse, m *pb.ModelInfo) bool {
	if info.GetBlockTokens() == 0 || info.GetKvBlocksTotal() == 0 || m.GetMaxContext() == 0 || m.GetMaxBlocksPerSeq() == 0 {
		e.fatal("the device describes itself without blocks or context", "block_tokens", info.GetBlockTokens(),
			"kv_blocks_total", info.GetKvBlocksTotal(), "max_context", m.GetMaxContext())
		return false
	}
	lim := info.GetLimits()
	scale := info.GetTimeScale()
	if scale <= 0 {
		scale = 1
	}
	e.mu.Lock()
	e.blockTokens = int(info.GetBlockTokens())
	e.kvTotal = int(info.GetKvBlocksTotal())
	e.maxBlocksPerSeq = int(m.GetMaxBlocksPerSeq())
	e.mu.Unlock()
	e.model = m.GetModel()
	e.epoch = info.GetEpoch()
	if e.cfg.Prefix {
		e.cache.Reset()
		e.latency = m.GetLatency()
		e.timeScale = scale
		e.slowdown.Store(0)
	}
	e.maxContext = int(m.GetMaxContext())
	e.maxBatch = orDefault(int(lim.GetMaxBatch()), 1024)
	e.maxOpenSeqs = orDefault(int(lim.GetMaxOpenSeqs()), 4096)
	e.maxStepTokens = orDefault(int(lim.GetMaxStepTokens()), 8192)
	e.eos = info.GetEosToken()
	// a call that waits behind a Step may wait for the longest Step the limits allow
	e.stepTimeout = time.Duration(float64(m.GetTStepMaxNs())*scale) + 2*time.Second
	e.cleanupTimeout = e.stepTimeout
	e.reserveCap = e.cfg.ReserveCap
	if e.cfg.Continuous {
		e.reserveCap = 0
	} else if e.reserveCap <= 0 {
		e.reserveCap = e.kvTotal / 4
	}
	e.ctxLim.Store(int64(min(e.maxContext, e.kvTotal*e.blockTokens)))
	e.deviceFree = e.kvTotal // after a Reset the pool is empty of allocations
	e.lastPoll = time.Now()
	return true
}

func orDefault(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}

// onFailure is the way a failed device call ends: whatever the engine believes about the device is wrong or lost. The jobs that
// were in a Step that was sent fail; the jobs that no Step included go back to the head of the queue; the engine recovers
// (Reset) in the next round. An unexpected failure (an engine bug, or a transport error) is logged as an error with the details.
func (e *Engine) onFailure(op string, err error) {
	switch {
	case device.IsDeviceError(err):
		e.log.Warn("device error", "op", op, "err", err)
	default:
		e.log.Error("device call failed", "op", op, "err", err, "code", device.Code(err).String(),
			"reason", device.ReasonOf(err).String(), "index", device.IndexOf(err))
	}
	e.loaded.Store(false)
	e.failBatch()
	e.faulted = true
}

// failBatch ends the attempt of every job of the batch: a job that a Step included fails (its tokens may be partly delivered, a
// restart would repeat or lose some); a job that no Step included has nothing on the device and is queued again, with its tag
// and its seed. The lists of sequences and blocks to release are void: the device state is gone.
func (e *Engine) failBatch() {
	var back []*req
	for _, r := range slices.Clone(e.batch) {
		if r.stepped {
			e.fail(r)
		} else {
			back = append(back, r)
		}
	}
	e.requeue(back)
	e.batch = e.batch[:0]
	e.closeList, e.freeList = nil, nil
}

// recover brings the device back after a fault: everything the engine knew about the device is dropped,
// the device is reset, checked and given its model again. Block numbers are reused after a Reset, so the engine holds none from
// before.
func (e *Engine) recover() {
	e.loaded.Store(false)
	e.failBatch()
	e.reserve = e.reserve[:0]
	e.closeList, e.freeList = nil, nil
	e.log.Info("recovering the device")
	if !e.bringUp() {
		return
	}
	e.faulted = false
	e.loaded.Store(true)
	e.publishHeld()
	e.log.Info("the device is back", "epoch", e.epoch)
}
