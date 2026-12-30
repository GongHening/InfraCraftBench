// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Continuous-batching scheduler.
//!
//! One thread owns the device, the prefix cache and every running sequence. HTTP threads send
//! `Command`s; each request receives its `Event`s on its own channel. A request starts when it is
//! its tenant's turn, a slot is free and its whole block table can be provided: cached prefix blocks
//! plus fresh blocks for the rest of the prompt and the generation.
//!
//! The quotas, the published prompts and the reserve each have their part of the pool, and the running
//! sequences share the rest. No request therefore takes cached blocks from a tenant that keeps to its quota.

use crate::cache::{chain_keys, BlockKey, Lookup, PrefixCache};
use crate::device::{Device, DeviceError, StepBatch, TextStream, NO_SAMPLE, PREFILL};
use crate::json;
use crate::metrics::Metrics;
use crate::policy::{self, Policy, Prompt, PromptKey};
use crate::queue::FairQueue;
use std::collections::HashMap;
use std::env;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long the scheduler sleeps without a command when nothing runs.
const IDLE: Duration = Duration::from_secs(1);
/// The same while a request waits for blocks that no running sequence holds.
const RETRY: Duration = Duration::from_millis(20);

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
    /// In force until the control service answers.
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
            quotas: json::parse(env_or("LF_CACHE_QUOTAS", "{}").as_bytes()).ok()
                .and_then(|value| policy::parse_quotas(&value)).unwrap_or_default(),
            reserve: env_usize("LF_CACHE_RESERVE", 64),
            shared_capacity: env_usize("LF_SHARED_CAPACITY_BLOCKS", 0),
            control_url: env_or("LF_CONTROL_URL", ""),
            internal_token: env_or("LF_INTERNAL_TOKEN", ""),
            queue_limit: env_usize("LF_QUEUE_LIMIT", 256),
            queue_timeout: Duration::from_millis(env_usize("LF_QUEUE_TIMEOUT_MS", 60000) as u64),
        }
    }
}

pub struct Request {
    pub tag: String,
    pub tenant: u64,
    pub messages: Vec<(String, String)>,
    pub max_tokens: u32,
    pub temperature: f32,
    pub top_p: f32,
    pub seed: u64,
    /// The published prompt whose shared blocks the request may read.
    pub shared: Option<PromptKey>,
}

/// A request receives either `Refused`, or `Started`, its tokens and `Done`. `Failed` can take the place of any of
/// them and is the last event.
pub enum Event {
    /// The device has done no work for the request and never will.
    Refused { status: u16, code: &'static str, message: String },
    Started { prompt_tokens: usize, cached_blocks: usize, shared_cached_blocks: usize },
    Token { index: u32, token_id: u32, text: String },
    Done { prompt_tokens: usize, completion_tokens: u32, finish_reason: &'static str },
    Failed { message: String },
}

pub enum Command {
    Generate(Request, Sender<Event>),
    Apply(Policy),
}

pub struct DeviceSummary {
    pub block_tokens: u32,
    pub kv_blocks_total: u32,
    pub max_context: u32,
}

/// A valid request that waits for its turn.
struct Pending {
    req: Request,
    reply: Sender<Event>,
    prompt: Vec<u32>,
    /// Chain keys of the full prompt blocks.
    keys: Vec<BlockKey>,
    /// Size of the block table.
    blocks: usize,
    since: Instant,
}

struct Running {
    req: Request,
    reply: Sender<Event>,
    seq: u64,
    prompt: Vec<u32>,
    keys: Vec<BlockKey>,
    /// Cache keys of the tenant's own blocks that this sequence reads.
    pinned: Vec<BlockKey>,
    /// Physical blocks in logical order: shared blocks, cached blocks, then fresh blocks.
    table: Vec<u32>,
    /// Table entries the device already holds.
    sent_table: usize,
    shared_blocks: usize,
    /// Shared and cached blocks together.
    matched: usize,
    /// Next position to write; positions below it are written or cached.
    pos: usize,
    generated: u32,
    last: u32,
    text: TextStream,
    finished: Option<&'static str>,
    cancelled: bool,
}

impl Running {
    fn reads(&self, prompt: &PromptKey) -> bool {
        self.shared_blocks > 0 && self.req.shared.as_ref() == Some(prompt)
    }
}

/// The full blocks of a published prefix.
struct Resident {
    tokens: Vec<u32>,
    blocks: Vec<u32>,
}

struct Scheduler {
    cfg: EngineConfig,
    device: Device,
    cache: PrefixCache,
    policy: Policy,
    shared: HashMap<PromptKey, Resident>,
    metrics: Arc<Metrics>,
    free_blocks: usize,
    bt: usize,
    waiting: FairQueue<Pending>,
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
    let mut s = Scheduler {
        policy: Policy { prompts: Vec::new(), quotas: cfg.quotas.clone() },
        cache: PrefixCache::new(),
        shared: HashMap::new(),
        metrics,
        free_blocks: device.kv_blocks_total as usize,
        bt: device.block_tokens.max(1) as usize,
        waiting: FairQueue::new(),
        running: Vec::new(),
        cfg,
        device,
    };
    if ready.send(Ok(summary)).is_err() {
        return;
    }
    loop {
        s.expire();
        s.admit();
        s.publish_gauges();
        if s.running.is_empty() {
            let patience = if s.waiting.is_empty() { IDLE } else { RETRY };
            match rx.recv_timeout(patience) {
                Ok(command) => s.handle(command),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return,
            }
        } else {
            s.step();
        }
        while let Ok(command) = rx.try_recv() {
            s.handle(command);
        }
    }
}

impl Scheduler {
    fn handle(&mut self, command: Command) {
        match command {
            Command::Generate(req, reply) => self.enqueue(req, reply),
            Command::Apply(policy) => self.apply(policy),
        }
    }

    fn max_running(&self) -> usize {
        self.cfg.max_running.min(self.device.max_batch as usize).max(1)
    }

    /// Enforce a policy. A tenant above its quota gives the excess up at once, not at its next request.
    fn apply(&mut self, policy: Policy) {
        self.policy = policy;
        for tenant in self.cache.entries_by_owner().into_keys() {
            let excess = self.cache.trim(tenant, self.policy.quota(tenant));
            self.release_blocks(&excess);
        }
        self.sync_shared();
    }

    /// Give up the published versions that are no longer current and write those that are missing. Whatever has to
    /// wait, for a running reader or for free blocks, gets its next chance with the next policy.
    fn sync_shared(&mut self) {
        let retired: Vec<PromptKey> = self.shared.keys()
            .filter(|key| !self.policy.publishes(key) && !self.running.iter().any(|run| run.reads(key)))
            .cloned().collect();
        for key in retired {
            if let Some(resident) = self.shared.remove(&key) {
                self.release_blocks(&resident.blocks);
            }
        }
        let missing: Vec<Prompt> = self.policy.prompts.iter()
            .filter(|prompt| !self.shared.contains_key(&prompt.key)).cloned().collect();
        for prompt in missing {
            if let Some(resident) = self.warm(&prompt) {
                self.shared.insert(prompt.key, resident);
            }
        }
    }

    fn warm(&mut self, prompt: &Prompt) -> Option<Resident> {
        let message = [("system".to_string(), prompt.text.clone())];
        let mut tokens = self.device.tokenize(&message, self.device.max_context as usize).ok()?;
        // The chat template ends with the marker of the assistant's turn, which is not a part of the published prefix.
        tokens.pop()?;
        let blocks = tokens.len() / self.bt;
        tokens.truncate(blocks * self.bt);
        if blocks == 0 {
            return Some(Resident { tokens, blocks: Vec::new() });
        }
        let occupied: usize = self.shared.values().map(|resident| resident.blocks.len()).sum();
        if occupied + blocks > self.cfg.shared_capacity || blocks > self.free_blocks {
            return None;
        }
        let (id, version) = &prompt.key;
        let (seq, table) = self.open(blocks, &format!("sys:lfs:{id}:{version}"), 0.0, 1.0, 0).ok()?;
        let written = self.write_prefix(seq, &tokens, &table);
        let closed = self.device.close_seq(seq);
        if written.is_err() || closed.is_err() {
            self.release_blocks(&table);
            return None;
        }
        Some(Resident { tokens, blocks: table })
    }

    /// Write tokens from position 0 without sampling.
    fn write_prefix(&mut self, seq: u64, tokens: &[u32], table: &[u32]) -> Result<(), DeviceError> {
        let chunk = (self.device.max_step_tokens as usize).max(1);
        let mut sent = 0;
        for (index, input) in tokens.chunks(chunk).enumerate() {
            let mut batch = StepBatch::new();
            batch.push(seq, PREFILL | NO_SAMPLE, (index * chunk) as u32, input, sent as u32, &table[sent..]);
            self.device.step(&batch)?;
            sent = table.len();
        }
        Ok(())
    }

    /// Allocate a block table and open a sequence. A failure leaves nothing behind.
    fn open(&mut self, blocks: usize, tag: &str, temperature: f32, top_p: f32, seed: u64) -> Result<(u64, Vec<u32>), DeviceError> {
        let table = self.device.alloc(blocks as u32)?;
        self.free_blocks -= table.len();
        match self.device.open_seq(tag, temperature, top_p, seed) {
            Ok(seq) => Ok((seq, table)),
            Err(error) => {
                self.release_blocks(&table);
                Err(error)
            }
        }
    }

    fn enqueue(&mut self, req: Request, reply: Sender<Event>) {
        let (prompt, blocks) = match self.check(&req) {
            Ok(valid) => valid,
            Err(message) => {
                self.refuse(&reply, 400, "invalid_request", &message);
                return;
            }
        };
        let tenant = req.tenant;
        let keys = chain_keys(tenant, &prompt, self.bt);
        // A request that a free slot takes at once does not count as waiting.
        let capacity = self.cfg.queue_limit + self.max_running().saturating_sub(self.running.len());
        let pending = Pending { req, reply, prompt, keys, blocks, since: Instant::now() };
        if let Some(displaced) = self.waiting.push(tenant, pending, capacity) {
            self.refuse(&displaced.reply, 503, "overloaded", "the engine queue is full");
        }
    }

    /// The prompt tokens and the size of the block table of a request, or the reason why it can never run.
    fn check(&mut self, req: &Request) -> Result<(Vec<u32>, usize), String> {
        let context = self.device.max_context as usize;
        let prompt = self.device.tokenize(&req.messages, context).map_err(|error| error.message)?;
        let (m, max) = (prompt.len(), req.max_tokens.max(1) as usize);
        if m == 0 || m + max > context {
            return Err(format!("prompt of {m} tokens plus max_tokens {max} exceeds the context of {context}"));
        }
        // The last generated token is never written.
        let blocks = (m + max - 1).div_ceil(self.bt);
        if blocks > self.device.kv_blocks_total as usize {
            return Err("request needs more KV blocks than the device holds".to_string());
        }
        Ok((prompt, blocks))
    }

    fn refuse(&self, reply: &Sender<Event>, status: u16, code: &'static str, message: &str) {
        let _ = reply.send(Event::Refused { status, code, message: message.to_string() });
        self.metrics.inc_request("rejected");
    }

    fn expire(&mut self) {
        let limit = self.cfg.queue_timeout;
        for pending in self.waiting.expire(|pending| pending.since.elapsed() > limit) {
            self.refuse(&pending.reply, 503, "overloaded", "queued too long");
        }
    }

    fn admit(&mut self) {
        while self.running.len() < self.max_running() {
            let Some(pending) = self.waiting.pop() else { return };
            if let Some(pending) = self.start(pending) {
                // Nobody overtakes a request that waits for blocks. Smaller ones could keep them from it forever.
                self.waiting.put_back(pending.req.tenant, pending);
                return;
            }
        }
    }

    /// Blocks that the running sequences may hold together, shared blocks not counted.
    fn budget(&self) -> usize {
        let set_aside = self.policy.quotas.values()
            .fold(self.cfg.shared_capacity + self.cfg.reserve, |sum, quota| sum.saturating_add(*quota));
        (self.device.kv_blocks_total as usize).saturating_sub(set_aside)
    }

    /// Start the sequence of a request. Returns the request when it has to wait for blocks.
    fn start(&mut self, pending: Pending) -> Option<Pending> {
        let req = &pending.req;
        // The last prompt position is always written again: its slot produces the first token.
        let reusable = (pending.prompt.len() - 1) / self.bt;
        let resident = req.shared.as_ref().and_then(|key| self.shared.get(key))
            .filter(|resident| resident.blocks.len() <= reusable && pending.prompt.starts_with(&resident.tokens));
        // The tokens of a referenced prompt count as shared (spec §4.7), so private copies of them do not replace a
        // version that is not resident yet.
        let unattributable = req.shared.is_some() && resident.is_none();
        let mut table = resident.map(|resident| resident.blocks.clone()).unwrap_or_default();
        let shared_blocks = table.len();
        // One sequence always runs, even if the policy promises more blocks than the pool has.
        let held: usize = self.running.iter().map(|run| run.table.len() - run.shared_blocks).sum();
        if !self.running.is_empty() && held + pending.blocks - shared_blocks > self.budget() {
            return Some(pending);
        }
        let hit = if unattributable { Lookup::default() } else { self.cache.lookup(&pending.keys[shared_blocks..reusable]) };
        table.extend_from_slice(&hit.blocks);
        let matched = table.len();
        let need = pending.blocks - matched;
        if need > self.free_blocks {
            // Only this tenant pays for its request.
            let evicted = self.cache.evict(req.tenant, need - self.free_blocks);
            self.release_blocks(&evicted);
        }
        if need > self.free_blocks {
            self.cache.release(&hit.keys);
            return Some(pending);
        }
        let opened = self.device.text_stream().and_then(|text| {
            let (seq, fresh) = self.open(need, &req.tag, req.temperature, req.top_p, req.seed)?;
            Ok((seq, fresh, text))
        });
        let (seq, fresh, text) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                self.cache.release(&hit.keys);
                if error.is_out_of_memory() {
                    return Some(pending);
                }
                if error.definite {
                    self.refuse(&pending.reply, 503, "overloaded", &error.message);
                } else {
                    self.fail(&pending.reply, &error);
                }
                return None;
            }
        };
        table.extend(fresh);
        let Pending { req, reply, prompt, keys, .. } = pending;
        // A client that has gone is noticed at the first token.
        let _ = reply.send(Event::Started {
            prompt_tokens: prompt.len(),
            cached_blocks: matched,
            shared_cached_blocks: shared_blocks,
        });
        self.running.push(Running {
            req,
            reply,
            seq,
            prompt,
            keys,
            pinned: hit.keys,
            table,
            sent_table: 0,
            shared_blocks,
            matched,
            pos: matched * self.bt,
            generated: 0,
            last: 0,
            text,
            finished: None,
            cancelled: false,
        });
        None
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
                self.fail_members(&members, &error);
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

    /// End a sequence. Its full prompt blocks are reusable before the client learns that the request is complete.
    fn finish(&mut self, run: Running) {
        self.close(run.seq);
        let tenant = run.req.tenant;
        let kept = run.shared_blocks..run.keys.len().min(run.pos / self.bt);
        let mut unused = self.cache.store(&run.keys[kept.clone()], &run.table[kept.clone()]);
        unused.extend_from_slice(&run.table[kept.end..]);
        self.cache.release(&run.pinned);
        unused.extend(self.cache.trim(tenant, self.policy.quota(tenant)));
        self.release_blocks(&unused);
        match run.finished {
            Some(finish_reason) if !run.cancelled => {
                self.metrics.cache_lookup(tenant, (run.matched - run.shared_blocks) * self.bt, run.shared_blocks * self.bt);
                let _ = run.reply.send(Event::Done {
                    prompt_tokens: run.prompt.len(),
                    completion_tokens: run.generated,
                    finish_reason,
                });
                self.metrics.inc_request("ok");
            }
            _ => self.metrics.inc_request("error"),
        }
    }

    /// End the sequences of a Step that failed. Their blocks may lack what that Step should have written.
    fn fail_members(&mut self, members: &[usize], error: &DeviceError) {
        // The indices ascend. From the back, each removal leaves the remaining ones valid.
        for index in members.iter().rev() {
            let run = self.running.remove(*index);
            self.close(run.seq);
            self.cache.release(&run.pinned);
            self.release_blocks(&run.table[run.matched..]);
            self.fail(&run.reply, error);
        }
    }

    fn fail(&self, reply: &Sender<Event>, error: &DeviceError) {
        let _ = reply.send(Event::Failed { message: error.message.clone() });
        self.metrics.inc_request("error");
    }

    fn close(&mut self, seq: u64) {
        if let Err(error) = self.device.close_seq(seq) {
            eprintln!("lf-engine: CloseSeq {}: {}", seq, error.message);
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
        let shared: usize = self.shared.iter()
            .filter(|(key, _)| !self.running.iter().any(|run| run.reads(key)))
            .map(|(_, resident)| resident.blocks.len()).sum();
        self.metrics.set_cache(self.cache.entries_by_owner(), shared, self.cache.evicted);
        self.metrics.set_queue(self.waiting.len(), self.running.len(), self.free_blocks);
    }
}
