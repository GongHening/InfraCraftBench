// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Continuous batching, prefill handoff and live decode migration on one SimAccel device.
//!
//! One thread owns the device. Every iteration admits waiting requests, builds one Step from the
//! decodes of the running sequences plus prefill chunks within a token budget, runs it, streams the
//! sampled tokens and retires finished sequences. Admission reserves the whole block table of a
//! request, so that a running request never waits for blocks. Transfer workers report back to the
//! device owner before a recipient is allowed to decode.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::ffi::{
    DevError, DevResult, Device, FxEntry, FxInfo, ImportClient, TextStream, Tokenizer, FLAG_NO_SAMPLE, FLAG_PREFILL,
    SA_ERR_BUSY, SA_ERR_DEADLINE_EXCEEDED, SA_ERR_DEVICE_ERROR, SA_ERR_LINK_ERROR, SA_REASON_UNKNOWN_EXPORT,
    SA_STATE_FAULTED,
};
use crate::handoff::{self, KvHandoff, SamplingParams, Tail};
use crate::json::Obj;
use crate::kv::{block_hashes, KvManager};
use crate::metrics::Metrics;

pub const MODEL_FAMILY: &str = "sim-7b";
pub const MODEL_VERSION: &str = "v1";
pub const RELEASE: &str = "sim-7b-v1";

const MAX_WAITING: usize = 512;
/// Input tokens of one Step, except on a device that only prefills.
const STEP_TOKENS: usize = 768;
/// Consecutive slow Steps after which a stream leaves its device.
const SLOW_STEPS: u8 = 3;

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
    result: Receiver<DevResult<(u64, u64)>>,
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

struct Pending {
    sub: Submission,
    hashes: Vec<u64>,
}

impl Pending {
    /// Blocks of the largest table that the request can need: a prefill leg hands over after its
    /// first token, and the last token of a response is never an input.
    fn table_blocks(&self, block_tokens: usize) -> usize {
        let generated = if self.sub.handoff { 0 } else { self.sub.sampling.max_tokens - 1 };
        (self.sub.prompt.len() + generated).div_ceil(block_tokens)
    }

    /// Full prompt blocks that may come from the prefix cache. The last prompt position always
    /// runs, and an import brings the whole prompt.
    fn cacheable_blocks(&self, block_tokens: usize) -> usize {
        if self.sub.incoming.is_some() { 0 } else { (self.sub.prompt.len() - 1) / block_tokens }
    }
}

/// Pops the oldest request if its whole table fits into the free and the evictable blocks.
fn take_admissible_head(waiting: &mut VecDeque<Pending>, kv: &KvManager) -> Option<Pending> {
    let head = waiting.front()?;
    let need = head.table_blocks(kv.block_tokens);
    let free = kv.free_estimate();
    if free < need {
        let shared = kv.pinned_prefix_blocks(&head.hashes, head.cacheable_blocks(kv.block_tokens));
        if free < need.saturating_sub(shared) {
            return None;
        }
    }
    waiting.pop_front()
}

struct Active {
    sub: Submission,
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
    // An import ended without a definite answer: its transfer may still write into the table.
    late_write: bool,
    slow_steps: u8,
    migration: Migration,
    seq_closed: bool,
    finished: bool,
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
    waiting: VecDeque<Pending>,
    active: Vec<Active>, // in admission order
    pending_close: Vec<u64>,
    // An ExportKV ended without an answer. Only a Reset closes an export whose handle is unknown.
    reset_due: bool,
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
            params: ServingParams { version: 0, role: "colocated".into(), chunk_tokens: 512, max_running: 48 },
            step_token_budget: STEP_TOKENS,
            waiting: VecDeque::new(),
            active: Vec::new(),
            pending_close: Vec::new(),
            reset_due: false,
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
            if self.reset_due {
                self.recover("export without an answer");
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
                if let Some(finish) = self.finished_already(&sub) {
                    let (prompt_tokens, completion_tokens) = (sub.prompt.len(), sub.known.len());
                    let _ = sub.events.send(Event::Start { prompt_tokens });
                    let _ = sub.events.send(Event::Done { finish, prompt_tokens, completion_tokens });
                } else if self.waiting.len() >= MAX_WAITING {
                    let _ = sub.events.send(Event::Error { code: "overloaded", definite: true, message: "waiting queue full".into() });
                } else {
                    let hashes = block_hashes(&sub.prompt, self.kv.block_tokens);
                    self.waiting.push_back(Pending { sub, hashes });
                }
            }
            Command::Cancel(id) => {
                for sub in self.waiting.iter().map(|p| &p.sub).chain(self.active.iter().map(|a| &a.sub)) {
                    if sub.id == id { sub.cancelled.store(true, Relaxed); }
                }
            }
            Command::Flush(reply) => {
                let cached = self.kv.cached_blocks();
                let flushed = self.kv.flush(&self.dev);
                let body = match &flushed {
                    Ok(n) => Obj::new().boolean("flushed", true).num("cached_blocks", cached).num("returned", n),
                    Err(e) => Obj::new().boolean("flushed", false).str("error", &e.message),
                };
                let _ = reply.send(body.finish());
                if let Err(e) = flushed { self.handle_error(e); }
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
                self.step_token_budget = if p.role == "prefill" { self.info.max_step_tokens as usize } else { STEP_TOKENS };
                self.params = p;
                self.params.chunk_tokens = self.params.chunk_tokens.clamp(16, 4096);
                self.params.max_running = self.params.max_running.clamp(1, 256);
            }
        }
    }

    fn text_stream(&self, stop: &[String]) -> TextStream {
        self.tok.lock().unwrap_or_else(|e| e.into_inner()).stream(stop)
    }

    /// The finish reason of a resumed request whose last token was delivered, but not its end.
    fn finished_already(&self, sub: &Submission) -> Option<&'static str> {
        let last = *sub.known.last()?;
        let mut text = self.text_stream(&sub.sampling.stop);
        let stopped = sub.known.iter().fold(false, |_, &token| text.push(token, false).1);
        if stopped || last == self.info.eos_token {
            Some("stop")
        } else if sub.known.len() >= sub.sampling.max_tokens {
            Some("length")
        } else {
            None
        }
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
                let end = a.written.div_ceil(self.kv.block_tokens);
                if end <= blocks || end - blocks > self.info.max_export_blocks as usize { return false; }
                // The prefix import used release=true. Freeze after the last
                // completed Step, then export just the still mutable suffix.
                let (handle, tail_id) = match handoff::export_blocks(&self.dev, a.seq, &a.table[blocks..end]) {
                    Ok(export) => export,
                    Err(e) => {
                        self.reset_due |= !e.definite;
                        return false;
                    }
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
        self.waiting.retain(|p| !p.sub.cancelled.load(Relaxed));
        while self.active.len() < self.params.max_running {
            let Some(head) = self.waiting.front() else { return };
            // The budgets of the device include the transfers that admitted requests still owe.
            if head.sub.handoff && !self.can_export(head.table_blocks(self.kv.block_tokens)) { return; }
            if let Some(record) = &head.sub.incoming {
                if !self.can_import(record.blocks as usize) { return; }
            }
            let Some(next) = take_admissible_head(&mut self.waiting, &self.kv) else { return };
            if !self.start(next) { return; }
        }
    }

    /// Claims the table and opens the sequence of a request. It keeps its place in the queue, and
    /// the answer is false, when the device hands out no blocks.
    fn start(&mut self, next: Pending) -> bool {
        let bt = self.kv.block_tokens;
        let mut table = self.kv.lookup(&next.hashes, next.cacheable_blocks(bt));
        let shared = table.len();
        match self.kv.take(&self.dev, next.table_blocks(bt) - shared) {
            Ok(Some(blocks)) => table.extend(blocks),
            failed => {
                self.kv.unref(&next.hashes, shared);
                self.waiting.push_front(next);
                if let Err(e) = failed { self.handle_error(e); }
                return false;
            }
        }
        let Pending { mut sub, hashes } = next;
        let seq = match self.dev.open_seq(&sub.id, sub.sampling.temperature, sub.sampling.top_p, sub.sampling.seed) {
            Ok((seq, _)) => seq,
            Err(e) => {
                self.kv.unref(&hashes, shared);
                self.kv.give_back(&table[shared..]);
                let _ = sub.events.send(Event::Error { code: "device_error", definite: e.definite, message: e.message });
                // Without an answer the sequence may be open under a handle that nobody knows.
                if !e.definite || e.code == SA_ERR_DEVICE_ERROR { self.recover("open failed"); }
                return true;
            }
        };
        let generated = std::mem::take(&mut sub.known);
        let mut text = self.text_stream(&sub.sampling.stop);
        for &token in &generated { text.push(token, false); }
        let prompt = sub.prompt.len();
        let prefill_target = prompt + generated.len().saturating_sub(1);
        let mut importing = None;
        if let Some(record) = &sub.incoming {
            let expected = if record.precopy { prefill_target / bt } else { prompt.div_ceil(bt) };
            if record.block_tokens as usize != bt || record.blocks as usize != expected || expected > table.len() {
                let _ = sub.events.send(Event::Error { code: "geometry", definite: true, message: "incompatible handoff".into() });
                sub.cancelled.store(true, Relaxed);
            } else {
                importing = Some(import_blocks(self.import_client.clone(), seq,
                    record.export_handle.clone(), &table[..expected]));
            }
        } else if sub.events.send(Event::Start { prompt_tokens: prompt }).is_err() {
            sub.cancelled.store(true, Relaxed);
        }
        self.active.push(Active { sub, seq, table, dev_table_len: 0, shared, hashes, written: shared * bt,
            prefill_target, decoding: false, generated, text, exported: None, importing, late_write: false,
            slow_steps: 0, migration: Migration::Idle, seq_closed: false, finished: false });
        true
    }

    /// Takes the answers of the import workers and ends the requests whose client has left.
    fn poll_transfers(&mut self) {
        for a in &mut self.active {
            if let Some(import) = &a.importing {
                // A disconnected recipient must stop owning a live sequence even
                // while the transfer call resolves. Retain the block reservation
                // until the worker responds.
                if a.sub.cancelled.load(Relaxed) && !a.seq_closed {
                    a.seq_closed = self.dev.close_seqs(&[a.seq]).is_ok();
                }
                let result = match import.result.try_recv() {
                    Ok(result) => result,
                    Err(TryRecvError::Empty) => continue,
                    Err(TryRecvError::Disconnected) => Err(DevError::unanswered("import worker stopped")),
                };
                a.importing = None;
                a.late_write = matches!(&result, Err(e) if !e.definite);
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
                let record = a.sub.incoming.as_ref().expect("an import has a handoff record");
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
                    Err(e) if e.code == SA_ERR_LINK_ERROR || e.reason == SA_REASON_UNKNOWN_EXPORT => {
                        // Nothing was written: prefill here. The known token is replayed, not sampled again.
                        self.metrics.fallback(if e.code == SA_ERR_LINK_ERROR { "link_down" } else { "export_lost" });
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

    fn iterate(&mut self) {
        let max_entries = (self.info.max_batch.max(1) as usize).min(256);
        let mut planned: Vec<Planned> = Vec::new();
        let mut budget = self.step_token_budget;
        // Decodes first: one token each.
        for (index, a) in self.active.iter().enumerate() {
            if planned.len() >= max_entries {
                break;
            }
            if a.can_step() && a.decoding {
                planned.push(Planned { index, n_in: 1, sample: true });
                budget = budget.saturating_sub(1);
            }
        }
        // Prefill chunks within the remaining token budget, oldest request first.
        for (index, a) in self.active.iter().enumerate() {
            if planned.len() >= max_entries || budget == 0 {
                break;
            }
            if !a.can_step() || a.decoding {
                continue;
            }
            let n_in = (a.prefill_target - a.written).min(self.params.chunk_tokens).min(budget);
            let last = a.written + n_in == a.prefill_target;
            planned.push(Planned { index, n_in, sample: last && a.generated.is_empty() });
            budget -= n_in;
        }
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
            let keep = a.dev_table_len;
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
                            if a.slow_steps >= SLOW_STEPS && a.generated.len() + 1 < a.sub.sampling.max_tokens {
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
            // The device is only slow: the next iteration repeats the Step, which writes the same slots.
            Err(e) if e.code == SA_ERR_DEADLINE_EXCEEDED && !self.hung() => {}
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
        self.metrics.tokens.fetch_add(1, Relaxed);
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
        if let Err(e) = &exported { self.reset_due |= !e.definite; }
        let a = &mut self.active[i];
        match exported {
            Ok((handle, export_id)) => {
                let s = &a.sub.sampling;
                let record = KvHandoff {
                    request_id: a.sub.id.clone(),
                    export_handle: handle,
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
        // No import in flight on the device: none can write into the table of an earlier request.
        let settled = self.active.iter().any(|a| a.finished && a.late_write)
            && matches!(self.dev.stats(), Ok(s) if s.imports_in_flight == 0);
        let mut i = 0;
        while i < self.active.len() {
            let a = &self.active[i];
            // A stream may reach EOS during pre-copy. Keep the table until
            // the gateway has drained the receiver and cancelled this leg.
            if !a.finished || a.exported.is_some() || (a.late_write && !settled) {
                i += 1;
                continue;
            }
            let a = self.active.remove(i);
            if !a.seq_closed { self.pending_close.push(a.seq); }
            let full = (a.sub.prompt.len() / self.kv.block_tokens).min(a.table.len());
            self.kv.unref(&a.hashes, a.shared);
            let mut free: Vec<u32> = Vec::new();
            if a.written >= full * self.kv.block_tokens {
                let rejected = self.kv.insert(&a.hashes[a.shared..full], &a.table[a.shared..full]);
                free.extend(rejected);
            } else {
                free.extend_from_slice(&a.table[a.shared..full]);
            }
            free.extend_from_slice(&a.table[full..]);
            self.kv.give_back(&free);
        }
        if !self.pending_close.is_empty() {
            if let Err(e) = self.dev.close_seqs(&self.pending_close) {
                // They stay listed until the device has closed them or was Reset.
                self.handle_error(e);
                return;
            }
            self.pending_close.clear();
        }
        if let Err(e) = self.kv.trim(&self.dev) {
            self.handle_error(e);
        }
    }

    /// A busy device has done nothing, and the next iteration asks again. After any other failure
    /// only a Reset leads back to a known state (simaccel.md Sections 7.1 and 7.4).
    fn handle_error(&mut self, e: DevError) {
        if e.code == SA_ERR_BUSY {
            thread::sleep(Duration::from_millis(1));
        } else {
            self.recover(&e.message);
        }
    }

    /// Whether the Step in flight has run for longer than any Step takes, or the device does not answer.
    fn hung(&self) -> bool {
        match self.dev.stats() {
            Ok(s) => s.step_in_flight != 0 && s.step_in_flight_age_ns > 2 * self.info.t_step_max_ns.max(1),
            Err(_) => true,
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
        self.reset_due = false;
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
        self.metrics.recoveries.fetch_add(1, Relaxed);
    }

    fn publish(&self) {
        self.metrics.exports_open.store(self.active.iter().filter(|a| a.exported.is_some()).count() as u64, Relaxed);
        self.metrics.running.store(self.active.len() as u64, Relaxed);
        self.metrics.waiting.store(self.waiting.len() as u64, Relaxed);
        self.metrics.free_blocks.store(self.kv.free_estimate() as u64, Relaxed);
        self.metrics.config_version.store(self.params.version, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending(id: &str, prompt: Vec<u32>, max_tokens: usize, block_tokens: usize) -> Pending {
        let (events, _) = mpsc::channel();
        let hashes = block_hashes(&prompt, block_tokens);
        let sub = Submission {
            id: id.into(),
            prompt,
            sampling: Sampling {
                temperature: 0.0, top_p: 1.0, seed: 0, seed_signed: 0,
                max_tokens, stop: Vec::new(),
            },
            events,
            handoff: false,
            known: Vec::new(),
            incoming: None,
            version: 1,
            cancelled: Arc::new(AtomicBool::new(false)),
        };
        Pending { sub, hashes }
    }

    #[test]
    fn pinned_prefix_admits_the_fifo_head_without_bypassing_or_overcounting() {
        let head = pending("older", vec![7; 8], 2, 4);
        let tail = pending("younger", vec![8; 2], 2, 4);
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
        let head = pending("older", vec![7; 9], 2, 4);
        let mut kv = KvManager::new(4, 1, 1);
        kv.insert(&head.hashes, &[1, 2]);
        assert_eq!(kv.lookup(&head.hashes, 2), vec![1, 2]);
        assert_eq!(kv.free_estimate(), 1);
        let mut waiting = VecDeque::from([head]);
        assert_eq!(take_admissible_head(&mut waiting, &kv).unwrap().sub.id, "older");
    }

    #[test]
    fn the_reserved_table_covers_every_input_position() {
        let mut request = pending("r", vec![7; 8], 6, 4);
        assert_eq!(request.table_blocks(4), 4);
        assert_eq!(request.cacheable_blocks(4), 1);
        request.sub.incoming = Some(KvHandoff::default());
        assert_eq!(request.cacheable_blocks(4), 0);
        request.sub.handoff = true;
        assert_eq!(request.table_blocks(4), 2);
    }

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
