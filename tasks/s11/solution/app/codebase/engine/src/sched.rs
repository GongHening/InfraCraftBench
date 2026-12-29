// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Continuous batching, prefill handoff and live decode migration on one SimAccel device.
//!
//! One thread owns the device. Every iteration admits waiting requests, builds one Step from the
//! decodes of the running sequences plus prefill chunks within a token budget, runs it, streams the
//! sampled tokens and retires finished sequences. Admission reserves a full table. Transfer
//! workers report back to the device owner before a recipient is allowed to decode.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::ffi::{
    DevError, Device, FxEntry, FxInfo, ImportClient, TextStream, Tokenizer, FLAG_NO_SAMPLE, FLAG_PREFILL, SA_ERR_BUSY,
    SA_ERR_DEADLINE_EXCEEDED, SA_ERR_DEVICE_ERROR, SA_ERR_STALE_EPOCH, SA_STATE_FAULTED,
};
use crate::handoff::{self, KvHandoff, SamplingParams, Tail};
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
    pub known: Vec<u32>,
    pub incoming: Option<KvHandoff>,
    pub version: u64,
    pub cancelled: Arc<AtomicBool>,
}

pub enum Event {
    Start { prompt_tokens: usize },
    Token { index: usize, token: u32, text: String },
    Done { finish: &'static str, prompt_tokens: usize, completion_tokens: usize },
    Error { code: &'static str, definite: bool, message: String },
    Handoff { json: String },
    Precopy { prefix: u64, json: String },
    Tail { prefix: u64, tail: Tail },
}

#[derive(Clone, Debug)]
pub struct ServingParams {
    pub version: u64,
    pub mode: String,
    pub role: String,
    pub chunk_tokens: usize,
    pub max_running: usize,
}

pub enum Move {
    Freeze,
    Resume,
    Install { tail: Tail, known: Vec<u32> },
}

pub enum Command {
    Migrate { id: String, prefix: u64, action: Move, reply: Sender<String> },
    Submit(Submission),
    Cancel(String),
    Flush(Sender<String>),
    State(Sender<String>),
    Config(ServingParams),
}

pub struct Setup {
    pub node: String,
    pub weights_dir: String,
    pub socket: String,
}

// Only Copying permits the source to decode with an outstanding export.
// Staged owns a prefix but has no right to sample. The last import grants it.
enum Migration {
    Idle,
    Copying { blocks: usize },
    Frozen { prefix: u64 },
    Staged,
    Installing { written: usize, reply: Sender<String> },
    Complete,
}

struct PendingImport {
    blocks: usize,
    result: Receiver<Result<(u64, u64), DevError>>,
}

fn import_blocks(client: Arc<ImportClient>, seq: u64, handle: String, blocks: &[u32]) -> PendingImport {
    let (tx, result) = mpsc::channel();
    let pending = PendingImport { blocks: blocks.len(), result };
    let blocks = blocks.to_vec();
    thread::spawn(move || {
        let _ = tx.send(client.import(seq, &handle, &blocks));
    });
    pending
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
    exported: Option<u64>,
    importing: Option<PendingImport>,
    slow_steps: u8,
    migration: Migration,
    seq_closed: bool,
    finished: bool,
    planned: bool,
}

impl Active {
    fn can_step(&self) -> bool {
        !self.finished && !self.sub.cancelled.load(Relaxed) && self.importing.is_none()
            && !matches!(self.migration, Migration::Staged)
            && (self.exported.is_none() || matches!(self.migration, Migration::Copying { .. }))
    }

    fn known(&self, from: usize, to: usize) -> Vec<u32> {
        let m = self.sub.prompt.len();
        (from..to).map(|p| if p < m { self.sub.prompt[p] } else { self.generated[p - m] }).collect()
    }
}

// StepResponse reports the charged device time, including a slowdown.
// Compare against this exact decode batch, independent of CPU/network jitter.
fn slow_decode(info: &FxInfo, batch: &[FxEntry], charged_ns: u64) -> bool {
    if charged_ns as f64 <= 2.5 * info.c0 || batch.iter().any(|e| e.flags & FLAG_PREFILL != 0) {
        return false;
    }
    let context: f64 = batch.iter().map(|e| f64::from(e.pos) + 1.0).sum();
    let expected = info.c0 + info.c3 * batch.len() as f64 + info.c4 * context;
    expected > 0.0 && charged_ns as f64 > 2.5 * expected
}

struct Planned {
    index: usize,
    n_in: usize,
    sample: bool,
}

pub struct Scheduler {
    dev: Device,
    import_client: Arc<ImportClient>,
    info: FxInfo,
    kv: KvManager,
    tok: Arc<Mutex<Tokenizer>>,
    metrics: Arc<Metrics>,
    setup: Setup,
    params: ServingParams,
    step_token_budget: usize,
    waiting: VecDeque<Submission>,
    active: Vec<Active>,
    next_order: u64,
    pending_close: Vec<u64>,
    generation: u64,
}

impl Scheduler {
    pub fn new(dev: Device, info: FxInfo, tok: Arc<Mutex<Tokenizer>>, metrics: Arc<Metrics>, setup: Setup) -> Scheduler {
        let bt = info.block_tokens.max(1) as usize;
        let kv = KvManager::new(bt, info.epoch, info.kv_blocks_total);
        let import_client = Arc::new(ImportClient::open(&setup.socket)
            .unwrap_or_else(|e| panic!("open import client: {}", e.message)));
        Scheduler {
            dev,
            import_client,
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
            }
            self.poll_transfers();
            self.retire();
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
            Command::Migrate { id, prefix, action, reply } => {
                // A tail is acknowledged by poll_transfers only after the
                // device has installed it. Other commands finish between Steps.
                let asynchronous = matches!(action, Move::Install { .. });
                let accepted = self.migrate(&id, prefix, action, reply.clone());
                if !accepted || !asynchronous {
                    let _ = reply.send(accepted.to_string());
                }
            }
            Command::Submit(sub) => {
                if self.waiting.len() >= 512 {
                    let _ = sub.events.send(Event::Error { code: "overloaded", definite: true, message: "waiting queue full".into() });
                } else {
                    self.waiting.push_back(sub);
                }
            }
            Command::Cancel(id) => {
                for sub in self.waiting.iter().chain(self.active.iter().map(|a| &a.sub)) {
                    if sub.id == id { sub.cancelled.store(true, Relaxed); }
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
                self.step_token_budget = if p.role == "prefill" { self.info.max_step_tokens as usize } else { 768 };
                self.params = p;
                self.params.chunk_tokens = self.params.chunk_tokens.clamp(16, 4096);
                self.params.max_running = self.params.max_running.clamp(1, 256);
            }
        }
    }

    fn blocks_for(&self, positions: usize) -> usize {
        let bt = self.kv.block_tokens;
        (positions + bt - 1) / bt
    }

    fn can_export(&self, blocks: usize) -> bool {
        // Include earlier reservations, even across a role change. A live
        // copy needs at most one export at a time (prefix, then tail).
        let pending = self.active.iter().filter(|a| a.sub.handoff || a.exported.is_some());
        pending.clone().count() < self.info.max_exports as usize &&
            pending.map(|a| a.table.len()).sum::<usize>() + blocks <= self.info.max_export_blocks as usize
    }

    fn can_import(&self, blocks: usize) -> bool {
        let pending = self.active.iter().filter_map(|a| a.importing.as_ref());
        pending.clone().count() < self.info.max_imports as usize &&
            pending.map(|p| p.blocks).sum::<usize>() + blocks <= self.info.max_import_blocks as usize
    }

    fn migrate(&mut self, id: &str, prefix: u64, action: Move, reply: Sender<String>) -> bool {
        if let Move::Install { tail, .. } = &action {
            if tail.blocks > self.info.max_import_blocks as usize || !self.can_import(tail.blocks) {
                return false;
            }
        }
        let Some(a) = self.active.iter_mut().find(|a| a.sub.id == id && !a.finished) else {
            return false;
        };
        if a.sub.cancelled.load(Relaxed) { return false; }
        match action {
            Move::Freeze => {
                let Migration::Copying { blocks } = a.migration else { return false };
                if a.exported != Some(prefix) { return false; }
                let bt = self.kv.block_tokens;
                let end = (a.written + bt - 1) / bt;
                if end <= blocks || end - blocks > self.info.max_export_blocks as usize { return false; }
                // The prefix import used release=true. Freeze after the last
                // completed Step, then export just the still mutable suffix.
                let Ok((handle, tail_id, _)) = self.dev.export_kv(a.seq, &a.table[blocks..end]) else {
                    return false;
                };
                a.exported = Some(tail_id);
                a.migration = Migration::Frozen { prefix };
                let tail = Tail { handle, first: blocks, blocks: end - blocks, written: a.written };
                if a.sub.events.send(Event::Tail { prefix, tail }).is_err() {
                    a.sub.cancelled.store(true, Relaxed);
                    return false;
                }
            }
            Move::Resume => {
                let matches = match a.migration {
                    Migration::Copying { .. } => a.exported == Some(prefix),
                    Migration::Frozen { prefix: old } => prefix == old,
                    _ => false,
                };
                if !matches { return false; }
                let Some(export) = a.exported else { return false };
                if self.dev.release_export(export).is_err() { return false; }
                a.exported = None;
                a.migration = Migration::Complete;
            }
            Move::Install { tail, known } => {
                let Some(h) = &a.sub.incoming else { return false };
                if !matches!(a.migration, Migration::Staged) || h.export_id != prefix ||
                    !tail.matches(h, &a.generated, &known) || tail.first + tail.blocks > a.table.len() {
                    return false;
                }
                // Advance tokenizer state only. The device already holds the
                // prefix and will receive every remaining written KV position.
                for &token in &known[a.generated.len()..] { a.text.push(token, false); }
                a.generated = known;
                a.migration = Migration::Installing { written: tail.written, reply };
                a.importing = Some(import_blocks(self.import_client.clone(), a.seq, tail.handle,
                    &a.table[tail.first..tail.first + tail.blocks]));
            }
        }
        true
    }

    fn admit(&mut self) {
        self.waiting.retain(|sub| !sub.cancelled.load(Relaxed));
        while self.active.len() < self.params.max_running {
            let Some(front) = self.waiting.front() else { break };
            let prompt = front.prompt.len();
            // Reserve a request's maximum live table before it writes anything. Outstanding
            // exports keep this reservation until the receiver acknowledges the transfer.
            let need = self.blocks_for(if front.handoff { prompt } else { prompt + front.sampling.max_tokens - 1 });
            if front.handoff && !self.can_export(need) { break; }
            if let Some(record) = &front.incoming {
                if !self.can_import(record.blocks as usize) { break; }
            }
            let hashes = block_hashes(&front.prompt, self.kv.block_tokens);
            let limit = if front.incoming.is_some() { 0 } else { (prompt - 1) / self.kv.block_tokens };
            let mut table = self.kv.lookup(&hashes, limit);
            let shared = table.len();
            match self.kv.take(&self.dev, need - shared) {
                Ok(Some(blocks)) => table.extend(blocks),
                result => {
                    self.kv.unref(&hashes, shared);
                    if let Err(e) = result { self.handle_error(e); }
                    break;
                }
            }
            let mut sub = self.waiting.pop_front().unwrap();
            let seq = match self.dev.open_seq(&sub.id, sub.sampling.temperature, sub.sampling.top_p, sub.sampling.seed) {
                Ok((seq, _)) => seq,
                Err(e) => {
                    self.kv.unref(&hashes, shared);
                    self.kv.give_back(&table[shared..]);
                    let _ = sub.events.send(Event::Error { code: "device_error", definite: e.definite, message: e.message.clone() });
                    if e.code == SA_ERR_DEVICE_ERROR { self.recover("open failed"); }
                    continue;
                }
            };
            let mut text = self.tok.lock().unwrap_or_else(|e| e.into_inner()).stream(&sub.sampling.stop);
            let generated = std::mem::take(&mut sub.known);
            for &token in &generated { text.push(token, false); }
            let prefill_target = prompt + generated.len().saturating_sub(1);
            let mut importing = None;
            if let Some(record) = &sub.incoming {
                let expected = if record.precopy {
                    prefill_target / self.kv.block_tokens
                } else {
                    self.blocks_for(prompt)
                };
                if record.block_tokens as usize != self.kv.block_tokens || record.blocks as usize != expected ||
                    expected > table.len() {
                    let _ = sub.events.send(Event::Error { code: "geometry", definite: true, message: "incompatible handoff".into() });
                    sub.cancelled.store(true, Relaxed);
                } else {
                    importing = Some(import_blocks(self.import_client.clone(), seq,
                        record.export_handle.clone(), &table[..expected]));
                }
            } else if sub.events.send(Event::Start { prompt_tokens: prompt }).is_err() {
                sub.cancelled.store(true, Relaxed);
            }
            self.next_order += 1;
            self.active.push(Active { sub, order: self.next_order, seq, table, dev_table_len: 0,
                shared, hashes, written: shared * self.kv.block_tokens, prefill_target, decoding: false,
                generated, text, importing, slow_steps: 0, migration: Migration::Idle,
                seq_closed: false, exported: None, finished: false, planned: false });
        }
    }

    fn poll_transfers(&mut self) {
        for a in &mut self.active {
            if let Some(rx) = &a.importing {
                // A disconnected recipient must stop owning a live sequence even
                // while the transfer call resolves. Retain the block reservation
                // until the worker responds.
                if a.sub.cancelled.load(Relaxed) && !a.seq_closed {
                    a.seq_closed = self.dev.close_seqs(&[a.seq]).is_ok();
                }
                let result = match rx.result.try_recv() {
                    Ok(r) => r,
                    Err(TryRecvError::Empty) => continue,
                    Err(TryRecvError::Disconnected) => {
                        let _ = a.sub.events.send(Event::Error { code: "device_error", definite: false, message: "import worker stopped".into() });
                        a.finished = true;
                        a.importing = None;
                        continue;
                    }
                };
                a.importing = None;
                self.metrics.observe_import(&result);
                if let Migration::Installing { written, reply } = &a.migration {
                    let applied = result.is_ok() && !a.sub.cancelled.load(Relaxed);
                    if applied {
                        a.written = *written;
                        a.decoding = true;
                    }
                    if reply.send(applied.to_string()).is_err() || !applied { a.finished = true; }
                    a.migration = Migration::Complete;
                    continue;
                }
                let record = a.sub.incoming.as_ref().unwrap();
                match result {
                    Ok(_) => {
                        a.written = record.resume_position();
                        a.decoding = true;
                        if record.precopy { a.migration = Migration::Staged; }
                    }
                    Err(e) if record.precopy => {
                        // The live source can still advance. Never prefill or
                        // sample on a failed speculative destination.
                        let _ = a.sub.events.send(Event::Error {
                            code: "precopy_failed", definite: true, message: e.message,
                        });
                        a.finished = true;
                    }
                    Err(e) if e.code == 13 || e.reason == 51 || e.code == SA_ERR_DEADLINE_EXCEEDED => {
                        // No partial KV is used after a failed transfer. Replay known tokens without sampling.
                        self.metrics.fallback(if e.reason == 51 { "export_lost" } else { "link_down" });
                        a.written = 0;
                    }
                    Err(e) => {
                        let _ = a.sub.events.send(Event::Error { code: "device_error", definite: false, message: e.message });
                        a.finished = true;
                    }
                }
                if !a.finished && a.sub.events.send(Event::Start { prompt_tokens: a.sub.prompt.len() }).is_err() {
                    a.sub.cancelled.store(true, Relaxed);
                }
            }
            if a.sub.cancelled.load(Relaxed) {
                if let Some(id) = a.exported {
                    // Local ids can always be released even when the link is down. Keep the
                    // blocks until the device confirms release or an earlier successful import.
                    if self.dev.release_export(id).is_err() { continue; }
                    a.exported = None;
                }
                a.finished = true;
            }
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
                        .filter(|(j, a)| *j != i && !a.planned && a.can_step() && a.exported.is_none() && !a.table.is_empty())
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
            if !self.active[i].can_step() || !self.active[i].decoding {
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
            if !self.active[i].can_step() || self.active[i].decoding {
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
            thread::sleep(Duration::from_millis(1));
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
            Ok((out, t_step)) => {
                self.metrics.observe_step(elapsed);
                let slow = slow_decode(&self.info, &entries, t_step);
                for (k, p) in planned.iter().enumerate() {
                    let a = &mut self.active[p.index];
                    a.dev_table_len = a.table.len();
                    a.written += p.n_in;
                    if a.decoding {
                        self.emit(p.index, out[k]);
                        let a = &mut self.active[p.index];
                        if slow && !a.finished && matches!(a.migration, Migration::Idle) &&
                            a.sub.incoming.is_some() {
                            a.slow_steps = a.slow_steps.saturating_add(1);
                            if a.slow_steps == 3 && a.generated.len() + 1 < a.sub.sampling.max_tokens {
                                self.export_handoff(p.index, true);
                            }
                        } else {
                            a.slow_steps = 0;
                        }
                    } else if a.written == a.prefill_target {
                        if p.sample {
                            self.emit(p.index, out[k]);
                            let a = &mut self.active[p.index];
                            if !a.finished {
                                a.decoding = true;
                            }
                            if a.sub.handoff && !a.finished {
                                self.export_handoff(p.index, false);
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
        if a.sub.cancelled.load(Relaxed) {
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
            a.sub.cancelled.store(true, Relaxed);
            a.finished = true;
            return;
        }
        if stopped || last {
            let finish = if stopped || token == eos { "stop" } else { "length" };
            let _ = a.sub.events.send(Event::Done { finish, prompt_tokens: a.sub.prompt.len(), completion_tokens: a.generated.len() });
            a.finished = true;
        }
    }

    fn export_handoff(&mut self, i: usize, precopy: bool) {
        let bt = self.kv.block_tokens as u32;
        let epoch = self.kv.epoch;
        let version = self.active[i].sub.version;
        let node = self.setup.node.clone();
        let a = &self.active[i];
        // The source reserves its maximum table up front. Never send unused
        // blocks, or the partially filled block that the next Step can modify.
        let blocks = if precopy { a.written / self.kv.block_tokens } else { a.table.len() };
        if precopy && (blocks == 0 || !self.can_export(a.table.len())) { return; }
        let exported = handoff::export_blocks(&self.dev, a.seq, &a.table[..blocks]);
        let a = &mut self.active[i];
        match exported {
            Ok((handle, export_id)) => {
                let s = &a.sub.sampling;
                let record = KvHandoff {
                    request_id: a.sub.id.clone(),
                    export_handle: handle.clone(),
                    export_id,
                    prompt_tokens: a.sub.prompt.len() as u32,
                    blocks: blocks as u32,
                    precopy,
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
                    prompt: a.sub.prompt.clone(),
                };
                a.exported = Some(export_id);
                let json = record.to_json();
                let event = if precopy {
                    a.migration = Migration::Copying { blocks };
                    Event::Precopy { prefix: export_id, json }
                } else {
                    Event::Handoff { json }
                };
                if a.sub.events.send(event).is_err() { a.sub.cancelled.store(true, Relaxed); }
            }
            Err(_) if precopy => {
                // A full export budget must not interrupt a healthy stream.
                a.migration = Migration::Complete;
            }
            Err(e) => {
                let _ = a.sub.events.send(Event::Error { code: "export_failed", definite: false, message: e.message });
                a.finished = true;
            }
        }
    }

    fn retire(&mut self) {
        let mut i = 0;
        while i < self.active.len() {
            // A stream may reach EOS during pre-copy. Keep the table until
            // the gateway has drained the receiver and cancelled this leg.
            if !self.active[i].finished || self.active[i].exported.is_some() {
                i += 1;
                continue;
            }
            let a = self.active.swap_remove(i);
            if !a.seq_closed { self.pending_close.push(a.seq); }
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
        let mut pending_imports = Vec::new();
        for a in self.active.drain(..) {
            let definite = a.generated.is_empty();
            let event = Event::Error { code: "device_error", definite, message: why.to_string() };
            if let Some(import) = a.importing {
                pending_imports.push((import, a.sub.events, event));
            } else {
                let _ = a.sub.events.send(event);
            }
        }
        self.pending_close.clear();
        let epoch = loop {
            match self.dev.reset() {
                Ok(epoch) => break epoch,
                Err(e) => {
                    eprintln!("engine: Reset failed: {}", e.message);
                    thread::sleep(Duration::from_millis(200));
                }
            }
        };
        // A first event on an incoming handoff ends the sender's export
        // ownership. Wait for imports aborted by Reset to answer first.
        for (import, events, event) in pending_imports {
            if let Ok(result) = import.result.recv() {
                self.metrics.observe_import(&result);
            }
            let _ = events.send(event);
        }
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
        self.metrics.exports_open.store(self.active.iter().filter(|a| a.exported.is_some()).count() as u64, Relaxed);
        self.metrics.running.store(self.active.len() as u64, Relaxed);
        self.metrics.waiting.store(self.waiting.len() as u64, Relaxed);
        self.metrics.free_blocks.store(self.kv.free_estimate() as u64, Relaxed);
        self.metrics.config_version.store(self.params.version, Relaxed);
    }
}

#[cfg(test)]
mod migration_tests {
    use super::*;

    #[test]
    fn slowdown_uses_the_batch_cost() {
        let info = FxInfo { c0: 100.0, c3: 10.0, c4: 2.0, ..Default::default() };
        let mut batch = [FxEntry { pos: 99, ..Default::default() }; 2];
        let nominal = 100 + 2 * 10 + 2 * 2 * 100;
        assert!(!slow_decode(&info, &batch, nominal));
        assert!(slow_decode(&info, &batch, nominal * 4));
        batch[1].flags = FLAG_PREFILL;
        assert!(!slow_decode(&info, &batch, nominal * 4));
    }
}
