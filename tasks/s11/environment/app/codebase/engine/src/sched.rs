// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Continuous-batching scheduler of one SimAccel device (colocated serving).
//!
//! One thread owns the device. Every iteration admits waiting requests, builds one Step from the
//! decodes of the running sequences plus prefill chunks within a token budget, runs it, streams the
//! sampled tokens and retires finished sequences. Blocks are taken lazily as positions advance;
//! when none can be found the youngest running sequence is preempted and recomputed later.

use std::collections::VecDeque;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::ffi::{
    DevError, Device, FxEntry, FxInfo, TextStream, Tokenizer, FLAG_NO_SAMPLE, FLAG_PREFILL, SA_ERR_BUSY,
    SA_ERR_DEADLINE_EXCEEDED, SA_ERR_DEVICE_ERROR, SA_ERR_STALE_EPOCH, SA_STATE_FAULTED,
};
use crate::handoff::{self, KvHandoff, SamplingParams};
use crate::json::Obj;
use crate::kv::{block_hashes, KvManager};
use crate::metrics::Metrics;

pub const MODEL_FAMILY: &str = "sim-7b";
pub const MODEL_VERSION: &str = "v1";
pub const RELEASE: &str = "sim-7b-v1";

#[derive(Clone, Debug)]
pub struct Sampling {
    pub temperature: f32,
    pub top_p: f32,
    pub seed: u64,
    pub seed_signed: i64,
    pub max_tokens: usize,
    pub stop: Vec<String>,
}

pub struct Submission {
    pub id: String,
    pub prompt: Vec<u32>,
    pub sampling: Sampling,
    pub events: Sender<Event>,
    pub arrived: Instant,
    pub handoff: bool,
}

struct Pending {
    sub: Submission,
    hashes: Vec<u64>,
}

fn take_admissible_head(waiting: &mut VecDeque<Pending>, kv: &KvManager) -> Option<Pending> {
    let head = waiting.front()?;
    let prompt = head.sub.prompt.len();
    let need = (prompt + 1).div_ceil(kv.block_tokens);
    let free = kv.free_estimate();
    if free < need {
        let limit = prompt.saturating_sub(1) / kv.block_tokens;
        let shared = kv.pinned_prefix_blocks(&head.hashes, limit);
        if free < need.saturating_sub(shared) {
            return None;
        }
    }
    waiting.pop_front()
}

pub enum Event {
    Start { prompt_tokens: usize },
    Token { index: usize, token: u32, text: String },
    Done { finish: &'static str, prompt_tokens: usize, completion_tokens: usize },
    Error { code: &'static str, definite: bool, message: String },
    Handoff { json: String },
}

#[derive(Clone, Debug)]
pub struct ServingParams {
    pub version: u64,
    pub mode: String,
    pub role: String,
    pub chunk_tokens: usize,
    pub max_running: usize,
}

pub enum Command {
    Submit(Submission),
    Cancel(String),
    Flush(Sender<String>),
    State(Sender<String>),
    Config(ServingParams),
}

pub struct Setup {
    pub node: String,
    pub weights_dir: String,
}

struct Active {
    sub: Submission,
    order: u64,
    seq: u64,
    table: Vec<u32>,
    dev_table_len: usize,
    shared: usize,
    hashes: Vec<u64>,
    written: usize,
    prefill_target: usize,
    decoding: bool,
    generated: Vec<u32>,
    text: TextStream,
    cancel_requested: bool,
    finished: bool,
    planned: bool,
}

impl Active {
    fn known(&self, from: usize, to: usize) -> Vec<u32> {
        let m = self.sub.prompt.len();
        (from..to).map(|p| if p < m { self.sub.prompt[p] } else { self.generated[p - m] }).collect()
    }
}

struct Planned {
    index: usize,
    n_in: usize,
    sample: bool,
}

pub struct Scheduler {
    dev: Device,
    info: FxInfo,
    kv: KvManager,
    tok: Arc<Mutex<Tokenizer>>,
    metrics: Arc<Metrics>,
    setup: Setup,
    params: ServingParams,
    step_token_budget: usize,
    waiting: VecDeque<Pending>,
    active: Vec<Active>,
    next_order: u64,
    pending_close: Vec<u64>,
    pilot_exports: Vec<(String, Instant)>,
    generation: u64,
}

impl Scheduler {
    pub fn new(dev: Device, info: FxInfo, tok: Arc<Mutex<Tokenizer>>, metrics: Arc<Metrics>, setup: Setup) -> Scheduler {
        let bt = info.block_tokens.max(1) as usize;
        let kv = KvManager::new(bt, info.epoch, info.kv_blocks_total);
        Scheduler {
            dev,
            info,
            kv,
            tok,
            metrics,
            setup,
            params: ServingParams { version: 0, mode: "colocated".into(), role: "colocated".into(), chunk_tokens: 512, max_running: 48 },
            step_token_budget: 768,
            waiting: VecDeque::new(),
            active: Vec::new(),
            next_order: 0,
            pending_close: Vec::new(),
            pilot_exports: Vec::new(),
            generation: 0,
        }
    }

    pub fn run(mut self, rx: Receiver<Command>) {
        let mut last_poll = Instant::now();
        loop {
            if self.active.is_empty() && self.waiting.is_empty() {
                match rx.recv_timeout(Duration::from_millis(250)) {
                    Ok(cmd) => self.command(cmd),
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
            while let Ok(cmd) = rx.try_recv() {
                self.command(cmd);
            }
            if last_poll.elapsed() >= Duration::from_secs(1) {
                last_poll = Instant::now();
                self.poll_health();
                self.reap_pilot_exports();
            }
            self.admit();
            if !self.active.is_empty() {
                self.iterate();
            }
            self.retire();
            self.publish();
        }
    }

    fn command(&mut self, cmd: Command) {
        match cmd {
            Command::Submit(sub) => {
                if self.waiting.len() >= 512 {
                    let _ = sub.events.send(Event::Error { code: "overloaded", definite: true, message: "waiting queue full".into() });
                } else {
                    let hashes = block_hashes(&sub.prompt, self.kv.block_tokens);
                    self.waiting.push_back(Pending { sub, hashes });
                }
            }
            Command::Cancel(id) => {
                for a in self.active.iter_mut() {
                    if a.sub.id == id {
                        a.cancel_requested = true;
                    }
                }
            }
            Command::Flush(reply) => {
                let cached = self.kv.cached_blocks();
                let result = self.kv.flush(&self.dev);
                let body = match result {
                    Ok(n) => Obj::new().boolean("flushed", true).num("cached_blocks", cached).num("returned", n).finish(),
                    Err(e) => Obj::new().boolean("flushed", false).str("error", &e.message).finish(),
                };
                let _ = reply.send(body);
            }
            Command::State(reply) => {
                let body = Obj::new()
                    .str("node", &self.setup.node)
                    .num("running", self.active.len())
                    .num("waiting", self.waiting.len())
                    .num("reserve", self.kv.reserve_len())
                    .num("cached_blocks", self.kv.cached_blocks())
                    .num("free_estimate", self.kv.free_estimate())
                    .num("epoch", self.kv.epoch)
                    .num("block_tokens", self.kv.block_tokens)
                    .num("kv_blocks_total", self.info.kv_blocks_total)
                    .num("config_version", self.params.version)
                    .str("role", &self.params.role)
                    .finish();
                let _ = reply.send(body);
            }
            Command::Config(p) => {
                if p.role != "colocated" {
                    eprintln!("engine: role {} of config version {} is not supported; staying colocated", p.role, p.version);
                }
                self.params = ServingParams { role: "colocated".into(), ..p };
                self.params.chunk_tokens = self.params.chunk_tokens.clamp(16, 4096);
                self.params.max_running = self.params.max_running.clamp(1, 256);
            }
        }
    }

    fn blocks_for(&self, positions: usize) -> usize {
        let bt = self.kv.block_tokens;
        (positions + bt - 1) / bt
    }

    fn admit(&mut self) {
        while self.active.len() < self.params.max_running {
            let Some(Pending { sub, hashes }) = take_admissible_head(&mut self.waiting, &self.kv) else {
                return;
            };
            let m = sub.prompt.len();
            let limit = m.saturating_sub(1) / self.kv.block_tokens;
            let shared_blocks = self.kv.lookup(&hashes, limit);
            let text = {
                let tok = self.tok.lock().unwrap_or_else(|e| e.into_inner());
                tok.stream(&sub.sampling.stop)
            };
            let opened = self.dev.open_seq(&sub.id, sub.sampling.temperature, sub.sampling.top_p, sub.sampling.seed);
            let seq = match opened {
                Ok((seq, _epoch)) => seq,
                Err(e) => {
                    self.kv.unref(&hashes, shared_blocks.len());
                    let _ = sub.events.send(Event::Error { code: "device_error", definite: e.definite, message: e.message.clone() });
                    if e.code == SA_ERR_DEVICE_ERROR {
                        self.recover("open failed");
                    }
                    continue;
                }
            };
            if sub.events.send(Event::Start { prompt_tokens: m }).is_err() {
                self.kv.unref(&hashes, shared_blocks.len());
                self.pending_close.push(seq);
                continue;
            }
            let shared = shared_blocks.len();
            self.next_order += 1;
            self.active.push(Active {
                sub,
                order: self.next_order,
                seq,
                table: shared_blocks,
                dev_table_len: 0,
                shared,
                hashes,
                written: shared * self.kv.block_tokens,
                prefill_target: m,
                decoding: false,
                generated: Vec::new(),
                text,
                cancel_requested: false,
                finished: false,
                planned: false,
            });
        }
    }

    /// Makes the table of active[i] cover `positions` positions. Preempts younger unplanned
    /// sequences when the device has no block left. Returns false if it could not.
    fn ensure(&mut self, i: usize, positions: usize) -> bool {
        loop {
            let need = self.blocks_for(positions).saturating_sub(self.active[i].table.len());
            if need == 0 {
                return true;
            }
            match self.kv.take(&self.dev, need) {
                Ok(Some(blocks)) => {
                    self.active[i].table.extend(blocks);
                    return true;
                }
                Ok(None) => {
                    let victim = self
                        .active
                        .iter()
                        .enumerate()
                        .filter(|(j, a)| *j != i && !a.planned && !a.finished && !a.table.is_empty())
                        .max_by_key(|(_, a)| a.order)
                        .map(|(j, _)| j);
                    match victim {
                        Some(j) if self.active[j].order > self.active[i].order => self.preempt(j),
                        _ => {
                            self.preempt(i);
                            return false;
                        }
                    }
                }
                Err(e) => {
                    self.handle_error(e);
                    return false;
                }
            }
        }
    }

    fn preempt(&mut self, j: usize) {
        let a = &mut self.active[j];
        let owned: Vec<u32> = a.table[a.shared..].to_vec();
        let shared = a.shared;
        let hashes = a.hashes.clone();
        a.table.clear();
        a.dev_table_len = 0;
        a.shared = 0;
        a.written = 0;
        a.decoding = false;
        a.prefill_target = if a.generated.is_empty() { a.sub.prompt.len() } else { a.sub.prompt.len() + a.generated.len() - 1 };
        self.kv.unref(&hashes, shared);
        self.kv.give_back(&owned);
        self.metrics.preemptions.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn iterate(&mut self) {
        let max_entries = (self.info.max_batch.max(1) as usize).min(256);
        let mut planned: Vec<Planned> = Vec::new();
        let mut budget = self.step_token_budget;
        for a in self.active.iter_mut() {
            a.planned = false;
        }
        let generation = self.generation;
        let mut order: Vec<usize> = (0..self.active.len()).collect();
        order.sort_by_key(|i| self.active[*i].order);
        // Decodes first: one token each.
        for &i in &order {
            if planned.len() >= max_entries {
                break;
            }
            if self.active[i].finished || !self.active[i].decoding {
                continue;
            }
            let pos = self.active[i].written;
            if !self.ensure(i, pos + 1) {
                if self.generation != generation {
                    return;
                }
                continue;
            }
            self.active[i].planned = true;
            planned.push(Planned { index: i, n_in: 1, sample: true });
            budget = budget.saturating_sub(1);
        }
        // Prefill chunks within the remaining token budget, oldest first.
        for &i in &order {
            if planned.len() >= max_entries || budget == 0 {
                break;
            }
            if self.active[i].finished || self.active[i].decoding {
                continue;
            }
            let remaining = self.active[i].prefill_target - self.active[i].written;
            let chunk = remaining.min(self.params.chunk_tokens).min(budget);
            if chunk == 0 {
                continue;
            }
            let end = self.active[i].written + chunk;
            if !self.ensure(i, end) {
                if self.generation != generation {
                    return;
                }
                continue;
            }
            let last = end == self.active[i].prefill_target;
            let sample = last && self.active[i].generated.is_empty();
            self.active[i].planned = true;
            planned.push(Planned { index: i, n_in: chunk, sample });
            budget -= chunk;
        }
        // A preemption inside ensure() may have emptied the table of an entry planned before it.
        planned.retain(|p| !self.active[p.index].table.is_empty() && !self.active[p.index].finished);
        if planned.is_empty() {
            return;
        }
        let mut entries = Vec::with_capacity(planned.len());
        let mut tokens: Vec<u32> = Vec::new();
        let mut append: Vec<u32> = Vec::new();
        for p in &planned {
            let a = &self.active[p.index];
            let pos = a.written;
            let mut flags = 0;
            if a.decoding {
                tokens.push(*a.generated.last().expect("decoding without a token"));
            } else {
                flags |= FLAG_PREFILL;
                if !p.sample {
                    flags |= FLAG_NO_SAMPLE;
                }
                tokens.extend(a.known(pos, pos + p.n_in));
            }
            let keep = a.dev_table_len.min(a.table.len());
            append.extend_from_slice(&a.table[keep..]);
            entries.push(FxEntry {
                seq: a.seq,
                flags,
                pos: pos as u32,
                n_in: p.n_in as u32,
                keep: keep as u32,
                n_append: (a.table.len() - keep) as u32,
                reserved: 0,
            });
        }
        let started = Instant::now();
        let result = self.dev.step(&entries, &tokens, &append);
        let elapsed = started.elapsed();
        match result {
            Ok((out, _t_step)) => {
                self.metrics.observe_step(elapsed);
                for (k, p) in planned.iter().enumerate() {
                    let a = &mut self.active[p.index];
                    a.dev_table_len = a.table.len();
                    a.written += p.n_in;
                    if a.decoding {
                        self.emit(p.index, out[k]);
                    } else if a.written == a.prefill_target {
                        if p.sample {
                            self.emit(p.index, out[k]);
                            let a = &mut self.active[p.index];
                            if !a.finished {
                                a.decoding = true;
                            }
                            if a.sub.handoff && !a.finished {
                                self.pilot_handoff(p.index);
                            }
                        } else {
                            a.decoding = true;
                        }
                    }
                }
            }
            Err(e) => self.handle_error(e),
        }
    }

    fn emit(&mut self, i: usize, token: u32) {
        let eos = self.info.eos_token;
        let a = &mut self.active[i];
        if a.finished {
            return;
        }
        if a.cancel_requested {
            a.finished = true;
            return;
        }
        a.generated.push(token);
        let index = a.generated.len() - 1;
        let at_limit = a.generated.len() >= a.sub.sampling.max_tokens;
        let last = token == eos || at_limit;
        let (text, stopped) = a.text.push(token, last);
        self.metrics.tokens.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if a.sub.events.send(Event::Token { index, token, text }).is_err() {
            a.finished = true;
            return;
        }
        if stopped || last {
            let finish = if stopped || token == eos { "stop" } else { "length" };
            let _ = a.sub.events.send(Event::Done { finish, prompt_tokens: a.sub.prompt.len(), completion_tokens: a.generated.len() });
            a.finished = true;
        }
    }

    /// Pilot path (FENNEL_PD_PILOT=1): export the prompt KV and hand the request over.
    fn pilot_handoff(&mut self, i: usize) {
        let bt = self.kv.block_tokens as u32;
        let epoch = self.kv.epoch;
        let version = self.params.version;
        let node = self.setup.node.clone();
        let (seq, table) = {
            let a = &self.active[i];
            (a.seq, a.table.clone())
        };
        let exported = handoff::export_prefill(&self.dev, seq, &table);
        let a = &mut self.active[i];
        match exported {
            Ok((handle, export_id)) => {
                let s = &a.sub.sampling;
                let record = KvHandoff {
                    request_id: a.sub.id.clone(),
                    export_handle: handle.clone(),
                    export_id,
                    prompt_tokens: a.sub.prompt.len() as u32,
                    blocks: table.len() as u32,
                    block_tokens: bt,
                    first_token: a.generated.first().copied().unwrap_or(0),
                    sampling: SamplingParams {
                        temperature: s.temperature,
                        top_p: s.top_p,
                        seed: s.seed_signed,
                        max_tokens: s.max_tokens as u32,
                        stop: s.stop.clone(),
                    },
                    source_node: node,
                    source_epoch: epoch,
                    config_version: version,
                    prompt: Vec::new(),
                };
                let _ = a.sub.events.send(Event::Handoff { json: record.to_json() });
                let _ = a.sub.events.send(Event::Done { finish: "handoff", prompt_tokens: a.sub.prompt.len(), completion_tokens: 1 });
                self.pilot_exports.push((handle, Instant::now()));
            }
            Err(e) => {
                let _ = a.sub.events.send(Event::Error { code: "export_failed", definite: false, message: e.message });
            }
        }
        a.finished = true;
    }

    fn reap_pilot_exports(&mut self) {
        let ttl = Duration::from_millis(handoff::EXPORT_TTL_MS);
        let expired: Vec<String> = self.pilot_exports.iter().filter(|(_, t)| t.elapsed() >= ttl).map(|(h, _)| h.clone()).collect();
        if expired.is_empty() {
            return;
        }
        let _ = self.dev.release_exports(&expired);
        self.pilot_exports.retain(|(_, t)| t.elapsed() < ttl);
    }

    fn retire(&mut self) {
        let mut i = 0;
        while i < self.active.len() {
            if !self.active[i].finished {
                i += 1;
                continue;
            }
            let a = self.active.swap_remove(i);
            self.pending_close.push(a.seq);
            let full = (a.sub.prompt.len() / self.kv.block_tokens).min(a.table.len());
            let shared = a.shared.min(full);
            self.kv.unref(&a.hashes, shared);
            let mut free: Vec<u32> = Vec::new();
            if full > shared && a.written >= full * self.kv.block_tokens {
                let rejected = self.kv.insert(&a.hashes[shared..full], &a.table[shared..full]);
                free.extend(rejected);
            } else {
                free.extend_from_slice(&a.table[shared..full.max(shared)]);
            }
            free.extend_from_slice(&a.table[full.max(shared)..]);
            self.kv.give_back(&free);
        }
        if !self.pending_close.is_empty() {
            let seqs = std::mem::take(&mut self.pending_close);
            if let Err(e) = self.dev.close_seqs(&seqs) {
                eprintln!("engine: CloseSeq failed: {}", e.message);
            }
        }
        if let Err(e) = self.kv.trim(&self.dev) {
            self.handle_error(e);
        }
        // Keep the active list in admission order for fairness of the next Step.
        self.active.sort_by_key(|a| a.order);
    }

    fn handle_error(&mut self, e: DevError) {
        match e.code {
            SA_ERR_BUSY => thread::sleep(Duration::from_millis(1)),
            SA_ERR_DEADLINE_EXCEEDED => {
                let hung = match self.dev.stats() {
                    Ok(s) => s.step_in_flight != 0 && s.step_in_flight_age_ns > 2 * self.info.t_step_max_ns.max(1),
                    Err(_) => true,
                };
                if hung {
                    self.recover("step deadline");
                }
            }
            SA_ERR_DEVICE_ERROR | SA_ERR_STALE_EPOCH => self.recover(&e.message),
            _ => {
                eprintln!("engine: device call failed: {}", e.message);
                self.recover(&e.message);
            }
        }
    }

    fn poll_health(&mut self) {
        match self.dev.stats() {
            Ok(s) => {
                if s.state == SA_STATE_FAULTED || s.epoch != self.kv.epoch {
                    self.recover("device faulted or reset");
                }
            }
            Err(e) => eprintln!("engine: GetStats failed: {}", e.message),
        }
    }

    /// simaccel.md Section 7.1: fail what ran on the device, Reset, reload, resume.
    fn recover(&mut self, why: &str) {
        eprintln!("engine: recovering device ({})", why);
        for a in self.active.drain(..) {
            let definite = a.generated.is_empty();
            let _ = a.sub.events.send(Event::Error { code: "device_error", definite, message: why.to_string() });
        }
        self.pending_close.clear();
        self.pilot_exports.clear();
        let epoch = loop {
            match self.dev.reset() {
                Ok(epoch) => break epoch,
                Err(e) => {
                    eprintln!("engine: Reset failed: {}", e.message);
                    thread::sleep(Duration::from_millis(200));
                }
            }
        };
        loop {
            match self.dev.info(MODEL_FAMILY, MODEL_VERSION) {
                Ok(info) if info.model_loaded == 1 => {
                    self.info = info;
                    break;
                }
                Ok(_) => {
                    if let Err(e) = self.dev.load_model(MODEL_FAMILY, MODEL_VERSION, &self.setup.weights_dir) {
                        eprintln!("engine: LoadModel failed: {}", e.message);
                        thread::sleep(Duration::from_millis(500));
                    }
                }
                Err(e) => {
                    eprintln!("engine: GetDeviceInfo failed: {}", e.message);
                    thread::sleep(Duration::from_millis(200));
                }
            }
        }
        self.kv.reset(epoch, self.info.kv_blocks_total);
        self.generation += 1;
        self.metrics.recoveries.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn publish(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        self.metrics.running.store(self.active.len() as u64, Relaxed);
        self.metrics.waiting.store(self.waiting.len() as u64, Relaxed);
        self.metrics.free_blocks.store(self.kv.free_estimate() as u64, Relaxed);
        self.metrics.config_version.store(self.params.version, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn pending(id: &str, prompt: Vec<u32>, block_tokens: usize) -> Pending {
        let (events, _) = mpsc::channel();
        let hashes = block_hashes(&prompt, block_tokens);
        let sub = Submission {
            id: id.into(),
            prompt,
            sampling: Sampling {
                temperature: 0.0, top_p: 1.0, seed: 0, seed_signed: 0,
                max_tokens: 1, stop: Vec::new(),
            },
            events,
            arrived: Instant::now(),
            handoff: false,
        };
        Pending { sub, hashes }
    }

    #[test]
    fn pinned_prefix_admits_the_fifo_head_without_bypassing_or_overcounting() {
        let head = pending("older", vec![7; 8], 4);
        let tail = pending("younger", vec![8; 2], 4);
        let mut kv = KvManager::new(4, 1, 0);
        let hashes = head.hashes.clone();
        kv.insert(&hashes, &[1, 2]);
        let mut waiting = VecDeque::from([head, tail]);

        // Two evictable blocks are not enough for this three-block admission.
        assert!(take_admissible_head(&mut waiting, &kv).is_none());
        assert_eq!(waiting.len(), 2);

        // Only one full prefix block is reachable with this exact-boundary prompt.
        // A live reference does not increase total room by itself.
        assert_eq!(kv.lookup(&hashes, 1), vec![1]);
        assert!(take_admissible_head(&mut waiting, &kv).is_none());

        // Another reusable block makes the oldest request fit exactly.
        kv.give_back(&[3]);
        assert_eq!(take_admissible_head(&mut waiting, &kv).unwrap().sub.id, "older");
        assert_eq!(take_admissible_head(&mut waiting, &kv).unwrap().sub.id, "younger");
    }

    #[test]
    fn a_matching_pinned_prefix_can_admit_with_narrow_free_capacity() {
        // With a partial final prompt block the first two blocks are reusable.
        let head = pending("older", vec![7; 9], 4);
        let mut kv = KvManager::new(4, 1, 1);
        kv.insert(&head.hashes, &[1, 2]);
        assert_eq!(kv.lookup(&head.hashes, 2), vec![1, 2]);
        assert_eq!(kv.free_estimate(), 1);
        let mut waiting = VecDeque::from([head]);
        assert_eq!(take_admissible_head(&mut waiting, &kv).unwrap().sub.id, "older");
    }
}
