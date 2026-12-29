// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Continuous-batching scheduler.
//!
//! One thread owns the device, the prefix cache and every running sequence. HTTP threads send
//! `Command`s; each request receives its `Event`s on its own channel. A request is admitted when
//! its whole block table (cached prefix blocks plus fresh blocks for the rest of the prompt and the
//! generation) can be provided; when the pool is short, unreferenced cache entries are evicted.

use crate::cache::{chain_keys, BlockKey, Lookup, PrefixCache};
use crate::catalog::{self, Published};
use crate::device::{Device, StepBatch, TextStream, NO_SAMPLE, PREFILL};
use crate::metrics::Metrics;
use std::collections::{HashMap, VecDeque};
use std::env;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub listen: String,
    pub node: String,
    pub socket: String,
    pub model_id: String,
    pub model_version: String,
    pub model_path: String,
    pub merges: String,
    pub max_running: usize,
    pub prefill_chunk: usize,
    pub quotas: HashMap<u64, usize>,
    pub reserve: usize,
    pub shared_capacity: usize,
    pub control_url: String,
    pub internal_token: String,
    pub queue_limit: usize,
    pub queue_timeout: Duration,
}

fn env_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

impl EngineConfig {
    pub fn from_env() -> EngineConfig {
        EngineConfig {
            listen: env_or("LF_ENGINE_LISTEN", "0.0.0.0:8100"),
            node: env_or("IDD_NODE", "local"),
            socket: env_or("LF_DEVICE_SOCKET", "/run/idd/simaccel-0.sock"),
            model_id: env_or("LF_MODEL_ID", "sim-7b"),
            model_version: env_or("LF_MODEL_VERSION", "v1"),
            model_path: env_or("LF_MODEL_PATH", "/models/sim-7b-v1"),
            merges: env_or("LF_SIMTOK_MERGES", "/opt/infracraftbench/share/simtok-v0.merges"),
            max_running: env_usize("LF_MAX_RUNNING", 64),
            prefill_chunk: env_usize("LF_PREFILL_CHUNK", 512),
            quotas: match crate::json::parse(env_or("LF_CACHE_QUOTAS", "{}").as_bytes()) {
                Ok(crate::json::Value::Obj(map)) => map.into_iter().filter_map(|(id, quota)| {
                    Some((id.parse().ok()?, quota.text().parse().ok()?))
                }).collect(),
                _ => HashMap::new(),
            },
            shared_capacity: env_usize("LF_SHARED_CAPACITY_BLOCKS", 0),
            control_url: env_or("LF_CONTROL_URL", ""),
            internal_token: env_or("LF_INTERNAL_TOKEN", ""),
            reserve: env_usize("LF_CACHE_RESERVE", 64),
            queue_limit: env_usize("LF_QUEUE_LIMIT", 256),
            queue_timeout: Duration::from_millis(env_usize("LF_QUEUE_TIMEOUT_MS", 60000) as u64),
        }
    }
}

pub struct Request {
    pub tag: String,
    pub request_id: String,
    pub tenant: u64,
    pub messages: Vec<(String, String)>,
    pub max_tokens: u32,
    pub temperature: f32,
    pub top_p: f32,
    pub seed: u64,
    pub shared: Option<(String, u64)>,
}

pub enum Event {
    Start { prompt_tokens: usize, cached_blocks: usize, shared_cached_blocks: usize, cache_owner: u64 },
    Token { index: u32, token_id: u32, text: String },
    Done { prompt_tokens: usize, completion_tokens: u32, finish_reason: &'static str, hit_blocks: usize, cache_owner: u64 },
    Error { status: u16, code: &'static str, message: String },
}

pub enum Command {
    Generate(Request, Sender<Event>),
}

pub struct DeviceSummary {
    pub block_tokens: u32,
    pub kv_blocks_total: u32,
    pub max_context: u32,
}

struct Pending {
    req: Request,
    reply: Sender<Event>,
    enqueued: Instant,
}

struct Running {
    req: Request,
    reply: Sender<Event>,
    seq: u64,
    prompt: Vec<u32>,
    /// Chain keys of the full prompt blocks.
    keys: Vec<BlockKey>,
    /// Cache keys pinned by this sequence (its cached prefix).
    pinned: Vec<BlockKey>,
    /// Physical blocks in logical order: cached prefix, then fresh blocks.
    table: Vec<u32>,
    /// Table entries the device already holds.
    sent_table: usize,
    matched: usize,
    shared_blocks: usize,
    shared_key: Option<(String, u64)>,
    /// Next position to write; positions below it are written or cached.
    pos: usize,
    generated: u32,
    last: u32,
    text: TextStream,
    owner: u64,
    finished: Option<&'static str>,
    cancelled: bool,
}

enum Admission {
    Started(Running),
    Rejected,
    NoMemory(Pending),
}

struct Resident {
    tokens: Vec<u32>,
    blocks: Vec<u32>,
}

struct Scheduler {
    cfg: EngineConfig,
    device: Device,
    cache: PrefixCache,
    shared: HashMap<(String, u64), Resident>,
    metrics: Arc<Metrics>,
    free_blocks: usize,
    bt: usize,
    waiting: VecDeque<Pending>,
    running: Vec<Running>,
}

pub fn run(cfg: EngineConfig, rx: Receiver<Command>, ready: Sender<Result<DeviceSummary, String>>, metrics: Arc<Metrics>) {
    let device = match Device::open(&cfg.socket, &cfg.model_id, &cfg.model_version, &cfg.model_path, &cfg.merges) {
        Ok(device) => device,
        Err(message) => {
            let _ = ready.send(Err(message));
            return;
        }
    };
    let summary = DeviceSummary {
        block_tokens: device.block_tokens,
        kv_blocks_total: device.kv_blocks_total,
        max_context: device.max_context,
    };
    let bt = device.block_tokens.max(1) as usize;
    let free_blocks = device.kv_blocks_total as usize;
    let catalog = catalog::watch(cfg.control_url.clone(), cfg.internal_token.clone());
    let mut latest_catalog = Vec::new();
    let mut s = Scheduler {
        cfg,
        device,
        cache: PrefixCache::new(),
        shared: HashMap::new(),
        metrics,
        free_blocks,
        bt,
        waiting: VecDeque::new(),
        running: Vec::new(),
    };
    if ready.send(Ok(summary)).is_err() {
        return;
    }
    loop {
        if s.running.is_empty() && s.waiting.is_empty() {
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(command) => s.handle(command),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }
        loop {
            match rx.try_recv() {
                Ok(command) => s.handle(command),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => return,
            }
        }
        if let Ok(snapshot) = catalog.try_recv() {
            latest_catalog = snapshot;
        }
        s.sync_catalog(&latest_catalog);
        s.expire_waiting();
        s.admit();
        s.publish_gauges();
        if s.running.is_empty() {
            if !s.waiting.is_empty() {
                match rx.recv_timeout(Duration::from_millis(20)) {
                    Ok(command) => s.handle(command),
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
            continue;
        }
        s.step();
    }
}

impl Scheduler {
    fn sync_catalog(&mut self, snapshot: &[Published]) {
        let retired: Vec<_> = self.shared.keys().filter(|key| {
            !snapshot.iter().any(|entry| entry.id == key.0 && entry.version == key.1) &&
                !self.running.iter().any(|run| run.shared_key.as_ref() == Some(*key))
        }).cloned().collect();
        for key in retired {
            if let Some(resident) = self.shared.remove(&key) {
                self.release_blocks(&resident.blocks);
            }
        }
        let limit = self.cfg.shared_capacity;
        if snapshot.iter().try_fold(0usize, |total, entry| total.checked_add(entry.blocks)).map_or(true, |total| total > limit) {
            return;
        }
        let mut occupied: usize = self.shared.values().map(|resident| resident.blocks.len()).sum();
        for entry in snapshot {
            let key = (entry.id.clone(), entry.version);
            if self.shared.contains_key(&key) || entry.blocks == 0 || entry.blocks > limit.saturating_sub(occupied) {
                continue;
            }
            if let Some(resident) = self.warm(entry) {
                occupied += resident.blocks.len();
                self.shared.insert(key, resident);
            }
        }
    }

    fn warm(&mut self, entry: &Published) -> Option<Resident> {
        if entry.blocks > self.free_blocks.saturating_sub(self.cfg.reserve) {
            return None;
        }
        let mut tokens = self.device.tokenize(&[("system".into(), entry.text.clone())],
                                              self.device.max_context as usize).ok()?;
        // Remove the assistant turn marker before retaining the published prefix.
        tokens.pop()?;
        let bt = self.bt;
        if tokens.len() / bt != entry.blocks {
            return None;
        }
        tokens.truncate(entry.blocks * bt);
        let tag = format!("sys:lfs:{}:{}", entry.id, entry.version);
        let blocks = self.device.alloc(entry.blocks as u32).ok()?;
        self.free_blocks -= blocks.len();
        let seq = match self.device.open_seq(&tag, 0.0, 1.0, 0) {
            Ok(seq) => seq,
            Err(_) => {
                self.release_blocks(&blocks);
                return None;
            }
        };
        let chunk = (self.device.max_step_tokens as usize).max(1);
        let mut complete = true;
        for (index, new_tokens) in tokens.chunks(chunk).enumerate() {
            let mut batch = StepBatch::new();
            let append = if index == 0 { blocks.as_slice() } else { &[] };
            let keep = if index == 0 { 0 } else { blocks.len() as u32 };
            batch.push(seq, PREFILL | NO_SAMPLE, (index * chunk) as u32, new_tokens, keep, append);
            if self.device.step(&batch).is_err() {
                complete = false;
                break;
            }
        }
        let closed = self.device.close_seq(seq).is_ok();
        if complete && closed {
            Some(Resident { tokens, blocks })
        } else {
            self.release_blocks(&blocks);
            None
        }
    }

    fn max_running(&self) -> usize {
        self.cfg.max_running.min(self.device.max_batch as usize).max(1)
    }

    fn handle(&mut self, command: Command) {
        match command {
            Command::Generate(req, reply) => {
                if self.waiting.len() >= self.cfg.queue_limit {
                    let _ = reply.send(Event::Error { status: 503, code: "overloaded", message: "engine queue is full".to_string() });
                    self.metrics.inc_request("rejected");
                    return;
                }
                self.waiting.push_back(Pending { req, reply, enqueued: Instant::now() });
            }

        }
    }

    fn expire_waiting(&mut self) {
        let limit = self.cfg.queue_timeout;
        let mut kept = VecDeque::with_capacity(self.waiting.len());
        while let Some(pending) = self.waiting.pop_front() {
            if pending.enqueued.elapsed() > limit {
                let _ = pending.reply.send(Event::Error { status: 503, code: "overloaded", message: "queued too long".to_string() });
                self.metrics.inc_request("rejected");
            } else {
                kept.push_back(pending);
            }
        }
        self.waiting = kept;
    }

    fn admit(&mut self) {
        while self.running.len() < self.max_running() {
            let pending = match self.waiting.pop_front() {
                Some(pending) => pending,
                None => return,
            };
            match self.try_start(pending) {
                Admission::Started(run) => self.running.push(run),
                Admission::Rejected => {}
                Admission::NoMemory(pending) => {
                    self.waiting.push_front(pending);
                    return;
                }
            }
        }
    }

    fn reject(&self, reply: &Sender<Event>, status: u16, code: &'static str, message: String) -> Admission {
        let _ = reply.send(Event::Error { status, code, message });
        self.metrics.inc_request("rejected");
        Admission::Rejected
    }

    fn try_start(&mut self, pending: Pending) -> Admission {
        let Pending { req, reply, enqueued } = pending;
        let context = self.device.max_context as usize;
        let prompt = match self.device.tokenize(&req.messages, context) {
            Ok(prompt) => prompt,
            Err(error) => return self.reject(&reply, 400, "invalid_request", error.message),
        };
        let m = prompt.len();
        let max = req.max_tokens.max(1) as usize;
        if m == 0 || m + max > context {
            let message = format!("prompt of {} tokens plus max_tokens {} exceeds the context of {}", m, max, context);
            return self.reject(&reply, 400, "invalid_request", message);
        }
        let bt = self.bt;
        // The last prompt position is always written again: its slot produces the first token.
        let reusable = (m - 1) / bt;
        let keys = chain_keys(req.tenant, &prompt, bt);
        let total = (m + max - 1 + bt - 1) / bt;
        if total > self.device.kv_blocks_total as usize {
            return self.reject(&reply, 400, "invalid_request", "request needs more KV blocks than the device holds".to_string());
        }
        let resident = req.shared.as_ref().and_then(|key| self.shared.get(key)).filter(|resident| {
            prompt.starts_with(&resident.tokens) && resident.blocks.len() <= reusable
        });
        let shared_blocks = resident.map_or(0, |resident| resident.blocks.len());
        let shared_prefix = resident.map(|resident| resident.blocks.clone()).unwrap_or_default();
        let shared_key = req.shared.clone().filter(|_| shared_blocks > 0);
        let hit = if req.shared.is_some() && shared_blocks == 0 {
            Lookup::default()
        } else {
            self.cache.lookup(&keys[shared_blocks..reusable])
        };
        let matched = shared_blocks + hit.blocks.len();
        let need = total - matched;
        if need > self.free_blocks {
            let freed = self.cache.evict(req.tenant, need - self.free_blocks);
            self.release_blocks(&freed);
        }
        if need > self.free_blocks {
            self.cache.release(&hit.keys);
            return Admission::NoMemory(Pending { req, reply, enqueued });
        }
        let fresh = match self.device.alloc(need as u32) {
            Ok(blocks) => blocks,
            Err(error) => {
                self.cache.release(&hit.keys);
                if error.is_out_of_memory() {
                    return Admission::NoMemory(Pending { req, reply, enqueued });
                }
                return self.reject(&reply, 503, "overloaded", error.message);
            }
        };
        self.free_blocks -= need;
        let seq = match self.device.open_seq(&req.tag, req.temperature, req.top_p, req.seed) {
            Ok(seq) => seq,
            Err(error) => {
                self.cache.release(&hit.keys);
                self.release_blocks(&fresh);
                let status = if error.definite { 503 } else { 500 };
                return self.reject(&reply, status, "overloaded", error.message);
            }
        };
        let text = match self.device.text_stream() {
            Ok(text) => text,
            Err(error) => {
                let _ = self.device.close_seq(seq);
                self.cache.release(&hit.keys);
                self.release_blocks(&fresh);
                return self.reject(&reply, 500, "internal", error.message);
            }
        };
        let start = Event::Start {
            prompt_tokens: m, cached_blocks: matched, shared_cached_blocks: shared_blocks, cache_owner: 0,
        };
        if reply.send(start).is_err() {
            let _ = self.device.close_seq(seq);
            self.cache.release(&hit.keys);
            self.release_blocks(&fresh);
            self.metrics.inc_request("cancelled");
            return Admission::Rejected;
        }
        let mut table = shared_prefix;
        table.extend_from_slice(&hit.blocks);
        table.extend_from_slice(&fresh);
        Admission::Started(Running {
            req,
            reply,
            seq,
            prompt,
            keys,
            pinned: hit.keys,
            table,
            sent_table: 0,
            matched,
            shared_blocks,
            shared_key,
            pos: matched * bt,
            generated: 0,
            last: 0,
            text,
            owner: 0,
            finished: None,
            cancelled: false,
        })
    }

    fn step(&mut self) {
        let max_batch = self.max_running();
        let token_budget = (self.device.max_step_tokens as usize).max(1);
        let chunk = self.cfg.prefill_chunk.max(1);
        let mut batch = StepBatch::new();
        let mut members: Vec<usize> = Vec::new();
        let mut used = 0usize;
        for (index, run) in self.running.iter_mut().enumerate() {
            if batch.len() >= max_batch {
                break;
            }
            let m = run.prompt.len();
            let (flags, input): (u32, Vec<u32>) = if run.pos < m {
                let room = token_budget.saturating_sub(used);
                if room == 0 {
                    continue;
                }
                let n = (m - run.pos).min(chunk).min(room);
                let mut flags = PREFILL;
                if run.pos + n < m {
                    flags |= NO_SAMPLE;
                }
                (flags, run.prompt[run.pos..run.pos + n].to_vec())
            } else {
                if used + 1 > token_budget {
                    continue;
                }
                (0, vec![run.last])
            };
            let keep = run.sent_table as u32;
            let append: Vec<u32> = run.table[run.sent_table..].to_vec();
            batch.push(run.seq, flags, run.pos as u32, &input, keep, &append);
            run.sent_table = run.table.len();
            used += input.len();
            members.push(index);
        }
        if batch.len() == 0 {
            return;
        }
        let started = Instant::now();
        let output = match self.device.step(&batch) {
            Ok(output) => output,
            Err(error) => {
                let status = if error.definite { 503 } else { 500 };
                let message = error.message.clone();
                self.fail_members(&members, status, message);
                return;
            }
        };
        self.metrics.observe_step(started.elapsed(), batch.len());
        let eos = self.device.eos;
        for (slot, index) in members.iter().enumerate() {
            let run = &mut self.running[*index];
            run.pos += batch.n_in[slot] as usize;
            if batch.flags[slot] & NO_SAMPLE != 0 {
                continue;
            }
            let token = output[slot];
            run.generated += 1;
            run.last = token;
            let finished = token == eos || run.generated >= run.req.max_tokens.max(1);
            let text = run.text.push(token, finished).unwrap_or_default();
            let event = Event::Token { index: run.generated - 1, token_id: token, text };
            if run.reply.send(event).is_err() {
                run.cancelled = true;
            }
            if finished {
                run.finished = Some(if token == eos { "stop" } else { "length" });
            }
        }
        self.retire();
    }

    fn retire(&mut self) {
        let mut index = 0;
        while index < self.running.len() {
            if self.running[index].finished.is_some() || self.running[index].cancelled {
                let run = self.running.remove(index);
                self.finish(run);
            } else {
                index += 1;
            }
        }
    }

    fn finish(&mut self, run: Running) {
        let Running { req, reply, seq, prompt, keys, pinned, table, matched, shared_blocks, pos, generated, owner, finished, cancelled, .. } = run;
        if let Err(error) = self.device.close_seq(seq) {
            eprintln!("lf-engine: CloseSeq {}: {}", seq, error.message);
        }
        let bt = self.bt;
        let full = keys.len();
        let mut release = Vec::new();
        for (j, block) in table.iter().enumerate().skip(matched) {
            let written = (j + 1) * bt <= pos;
            if j < full && written && self.cache.insert(keys[j].clone(), *block) {
                continue;
            }
            release.push(*block);
        }
        self.cache.release(&pinned);
        self.release_blocks(&release);
        let quota = self.cfg.quotas.get(&req.tenant).copied().unwrap_or(0);
        let excess = self.cache.free_count(req.tenant).saturating_sub(quota);
        let reserve = self.cfg.reserve.saturating_sub(self.free_blocks);
        let freed = self.cache.evict(req.tenant, excess.max(reserve));
        self.release_blocks(&freed);
        match finished {
            Some(reason) if !cancelled => {
                let done = Event::Done {
                    prompt_tokens: prompt.len(),
                    completion_tokens: generated,
                    finish_reason: reason,
                    hit_blocks: matched,
                    cache_owner: owner,
                };
                self.metrics.cache_lookup(req.tenant, (matched - shared_blocks) * bt, shared_blocks * bt);
                let _ = reply.send(done);
                self.metrics.inc_request("ok");
            }
            _ => self.metrics.inc_request("cancelled"),
        }
        self.metrics.set_cache(self.cache.entries_by_owner(), self.cache.evicted);
    }

    fn fail_members(&mut self, members: &[usize], status: u16, message: String) {
        let mut indices: Vec<usize> = members.to_vec();
        indices.sort_unstable();
        for index in indices.into_iter().rev() {
            let run = self.running.remove(index);
            let _ = run.reply.send(Event::Error { status, code: "overloaded", message: message.clone() });
            if let Err(error) = self.device.close_seq(run.seq) {
                eprintln!("lf-engine: CloseSeq {}: {}", run.seq, error.message);
            }
            self.cache.release(&run.pinned);
            let fresh: Vec<u32> = run.table[run.matched..].to_vec();
            self.release_blocks(&fresh);
            self.metrics.inc_request("error");
        }
    }

    fn release_blocks(&mut self, blocks: &[u32]) {
        if blocks.is_empty() {
            return;
        }
        match self.device.free(blocks) {
            Ok(()) => self.free_blocks += blocks.len(),
            Err(error) => eprintln!("lf-engine: FreeBlocks of {} blocks failed: {}", blocks.len(), error.message),
        }
    }

    fn publish_gauges(&self) {
        self.metrics.set_shared_cache(self.shared.iter().filter(|(key, _)| {
            !self.running.iter().any(|running| running.shared_key.as_ref() == Some(*key))
        }).map(|(_, item)| item.blocks.len()).sum());
        self.metrics.set_queue(self.waiting.len(), self.running.len(), self.free_blocks);
    }

}
