// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The engine loop: admission, adapter slots, mixed prefill and decode Steps, and device recovery. Only this thread
//! talks to the device.

use crate::adapters::{split_release, AdapterRef, AdapterTable};
use crate::admission::{Admissions, Reservation};
use crate::catalog::Catalog;
use crate::config::Config;
use crate::device::{self, Device, DeviceError, Entry, Limits, Seq};
use crate::fetch::{Fetcher, Weights};
use crate::usage::{DeviceUsage, Usage};
use std::collections::{HashSet, VecDeque};
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

/// After a Reset or a restart of this process the loaded adapters stay where the router knows them.
const RESET_FREEZE: Duration = Duration::from_secs(30);
/// After a loss of all adapters each slot is filled once before any is reused.
const WIPE_FREEZE: Duration = Duration::from_secs(60);
const EPOCH_INTERVAL: Duration = Duration::from_millis(250);
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(1);
/// The node cache keeps a directory for 125 s after its time stamp.
const TOUCH_INTERVAL: Duration = Duration::from_secs(30);
const PIN_RETRY: Duration = Duration::from_secs(1);

pub enum Event {
    Start { prompt_tokens: usize, cold: bool },
    /// `finish` marks the last token of the output.
    Token { index: usize, token: u32, text: String, finish: Option<&'static str> },
    Error { status: u16, code: &'static str },
}

/// A request to generate `max_tokens` tokens, of which `generated` are known already.
pub struct Job {
    pub tag: String,
    pub usage_id: Option<String>,
    pub adapter: Option<AdapterRef>,
    pub messages: Vec<(String, String)>,
    pub max_tokens: usize,
    pub temperature: f32,
    pub top_p: f32,
    pub seed: u64,
    pub generated: Vec<u32>,
    /// So short that it may borrow the slot of a longer response.
    pub interactive: bool,
    /// It waited for an adapter load.
    pub cold: bool,
    /// When to stop waiting for an adapter slot.
    pub wait_until: Instant,
    pub reply: Sender<Event>,
    pub cancelled: Arc<AtomicBool>,
    pub reservation: Option<Reservation>,
}

impl Job {
    fn release(&self) -> Option<&str> {
        self.adapter.as_ref().map(|id| id.release.as_str())
    }

    fn refuse(&self, status: u16, code: &'static str) {
        let _ = self.reply.send(Event::Error { status, code });
    }
}

/// State shared between the scheduler thread and the HTTP threads.
pub struct Shared {
    pub node: String,
    pub usage_token: String,
    pub weights_dir: PathBuf,
    pub ready: AtomicBool,
    pub queued: AtomicUsize,
    pub running: AtomicUsize,
    pub steps: AtomicU64,
    pub resets: AtomicU64,
    pub tokens: AtomicU64,
    pub limits: Mutex<Limits>,
    pub step_slow: AtomicU64,
    pub adapters: Mutex<AdapterTable>,
    pub usage: Mutex<Usage>,
    pub device_usage: Mutex<DeviceUsage>,
    pub admissions: Arc<Mutex<Admissions>>,
    frozen_until: Mutex<Option<Instant>>,
}

impl Shared {
    pub fn new(config: &Config) -> io::Result<Shared> {
        Ok(Shared {
            node: config.node.clone(),
            usage_token: config.usage_token.clone(),
            weights_dir: config.data_dir.join("juniper/adapters"),
            ready: AtomicBool::new(false),
            queued: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            steps: AtomicU64::new(0),
            resets: AtomicU64::new(0),
            tokens: AtomicU64::new(0),
            limits: Mutex::new(Limits::default()),
            step_slow: AtomicU64::new(0),
            adapters: Mutex::new(AdapterTable::default()),
            usage: Mutex::new(Usage::default()),
            device_usage: Mutex::new(DeviceUsage::open(&config.data_dir.join("juniper/state"))?),
            admissions: Arc::new(Mutex::new(Admissions::default())),
            frozen_until: Mutex::new(None),
        })
    }

    fn freeze_slots(&self, duration: Duration) {
        let mut until = self.frozen_until.lock().unwrap();
        let end = Instant::now() + duration;
        *until = Some(until.map_or(end, |old| old.max(end)));
    }

    /// Whether the adapters that are loaded now have to stay, so that a full device takes no other one.
    pub fn slots_frozen(&self) -> bool {
        self.frozen_until.lock().unwrap().is_some_and(|until| Instant::now() < until)
    }
}

struct Running {
    job: Job,
    seq: Seq,
    lora: u32,
    /// The prompt and the output so far.
    tokens: Vec<u32>,
    prompt_len: usize,
    /// How many of `tokens` the sequence has processed.
    position: usize,
}

impl Running {
    /// Whether the next input is the token that was sampled last, and not a part of a longer prefill.
    fn decodes(&self) -> bool {
        self.position >= self.prompt_len && self.position + 1 == self.tokens.len()
    }
}

/// A decoder without a slot. It keeps its KV blocks and has the next slot that becomes free.
struct Parked {
    item: Running,
    id: AdapterRef,
    /// The release that has borrowed its slot.
    loan: String,
}

/// Who wants a slot.
enum Claim<'a> {
    Request { interactive: bool },
    Pin,
    /// A parked decoder, whose slot this release has borrowed.
    Return(&'a str),
}

enum Placement {
    Ready { handle: u32, cold: bool },
    Wait,
    Refuse(u16, &'static str),
}

const DELETED: Placement = Placement::Refuse(409, "adapter_version_deleted");
/// This engine cannot take the adapter now. Another one may, so the router does not give up yet.
const NO_SLOT: Placement = Placement::Refuse(503, "no_slot");

/// Modelled Step time from the device's latency constants (simaccel.md section 4).
#[derive(Default)]
struct Estimate {
    prefill_tokens: f64,
    prefill_pairs: f64,
    decode_seqs: f64,
    context: f64,
}

impl Estimate {
    fn add(&mut self, prefill: bool, n_input: usize, position: usize) {
        let n = n_input as f64;
        let p = position as f64;
        if prefill {
            self.prefill_tokens += n;
            self.prefill_pairs += n * p + n * (n + 1.0) / 2.0;
            self.context += p;
        } else {
            self.decode_seqs += 1.0;
            self.context += p + 1.0;
        }
    }

    fn nanos(&self, limits: &Limits, adapter_count: usize) -> f64 {
        limits.c0_ns
            + limits.c1_ns * self.prefill_tokens
            + limits.c2_ns * self.prefill_pairs
            + limits.c3_ns * self.decode_seqs
            + limits.c4_ns * self.context
            + adapter_count as f64 * limits.c5_ns
    }
}

pub fn run(config: Config, shared: Arc<Shared>, jobs: Receiver<Job>, ready: Sender<Result<(), String>>) {
    let mut engine = match Engine::open(config, shared) {
        Ok(engine) => engine,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    let _ = ready.send(Ok(()));
    engine.serve(jobs);
}

struct Engine {
    config: Config,
    shared: Arc<Shared>,
    device: Device,
    catalog: Arc<Catalog>,
    fetcher: Fetcher,
    pending: VecDeque<Job>,
    running: Vec<Running>,
    parked: Option<Parked>,
    /// Every release that the registry has deleted.
    deleted: HashSet<String>,
    /// Every release that an operator has pinned. No node evicts them.
    pinned: HashSet<String>,
    /// The pinned adapters that this node keeps loaded.
    pins: Vec<AdapterRef>,
    pin_retry: Instant,
    epoch: Option<u64>,
    epoch_checked: Instant,
    maintained: Instant,
    touched: Instant,
    /// A load stops all streams of the device, so there is at most one between two Steps.
    loaded: bool,
}

impl Engine {
    fn open(config: Config, shared: Arc<Shared>) -> Result<Engine, String> {
        let mut device = Device::open(&config.socket, &config.model_dir, &config.model_version)?;
        *shared.limits.lock().unwrap() = device.limits;
        let loaded = device.loaded().map_err(|error| error.message)?;
        let marker = config.data_dir.join("juniper/state/engine-started");
        if marker.exists() {
            shared.freeze_slots(if loaded.is_empty() { WIPE_FREEZE } else { RESET_FREEZE });
        } else {
            std::fs::write(&marker, b"").map_err(|error| error.to_string())?;
        }
        eprintln!("juniper-engine: device ready: {} adapters resident", loaded.len());
        for (handle, release) in loaded {
            shared.adapters.lock().unwrap().insert(AdapterRef::unnamed(release), handle);
        }
        shared.ready.store(true, Ordering::SeqCst);
        let now = Instant::now();
        Ok(Engine {
            epoch: device.epoch().ok(),
            catalog: Catalog::follow(&config),
            fetcher: Fetcher::new(&config.fetcher),
            config,
            shared,
            device,
            pending: VecDeque::new(),
            running: Vec::new(),
            parked: None,
            deleted: HashSet::new(),
            pinned: HashSet::new(),
            pins: Vec::new(),
            pin_retry: now,
            epoch_checked: now,
            maintained: now,
            touched: now,
            loaded: false,
        })
    }

    fn serve(&mut self, jobs: Receiver<Job>) {
        while self.receive(&jobs) {
            self.loaded = false;
            if self.epoch_checked.elapsed() >= EPOCH_INTERVAL {
                self.check_epoch();
            }
            self.follow_catalog();
            self.maintain();
            self.drop_cancelled();
            self.restore_decoder();
            self.load_pins();
            self.admit();
            self.step_once();
        }
    }

    /// Queues the new jobs, and waits a moment for one if no sequence is open. False when the HTTP side has ended.
    fn receive(&mut self, jobs: &Receiver<Job>) -> bool {
        if self.running.is_empty() {
            match jobs.recv_timeout(Duration::from_millis(5)) {
                Ok(job) => self.pending.push_back(job),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return false,
            }
        }
        loop {
            match jobs.try_recv() {
                Ok(job) => self.pending.push_back(job),
                Err(TryRecvError::Empty) => return true,
                Err(TryRecvError::Disconnected) => return false,
            }
        }
    }

    // ---------------------------------------------------------------- catalog and upkeep

    fn follow_catalog(&mut self) {
        let Some(inventory) = self.catalog.take() else { return };
        let versions = &inventory.versions;
        let node = Some(self.config.node.as_str());
        self.deleted = versions.iter().filter(|v| v.deleted).map(|v| v.id.release.clone()).collect();
        self.pinned = versions.iter().filter(|v| v.pinned).map(|v| v.id.release.clone()).collect();
        self.pins =
            versions.iter().filter(|v| v.pinned && v.pin_node.as_deref() == node).map(|v| v.id.clone()).collect();
        for adapter in &mut self.shared.adapters.lock().unwrap().adapters {
            if let Some(version) = versions.iter().find(|v| v.id.release == adapter.id.release) {
                adapter.id = version.id.clone();
            }
        }
        self.remove_deleted();
        self.catalog.mark_applied(inventory.revision);
    }

    /// Ends the streams of deleted versions and unloads their releases.
    fn remove_deleted(&mut self) {
        for item in std::mem::take(&mut self.running) {
            if item.job.release().is_some_and(|release| self.deleted.contains(release)) {
                self.close(item).refuse(409, "adapter_version_deleted");
            } else {
                self.running.push(item);
            }
        }
        let loaded: Vec<(String, u32)> = {
            let table = self.shared.adapters.lock().unwrap();
            table.adapters.iter().map(|adapter| (adapter.id.release.clone(), adapter.handle)).collect()
        };
        for (release, handle) in loaded {
            if self.deleted.contains(&release) {
                self.unload(&release, handle);
            }
        }
    }

    fn maintain(&mut self) {
        if self.maintained.elapsed() < MAINTENANCE_INTERVAL {
            return;
        }
        self.maintained = Instant::now();
        self.fetcher.supervise();
        // In case the device refused an unload.
        self.remove_deleted();
        if self.touched.elapsed() >= TOUCH_INTERVAL {
            self.touched = Instant::now();
            for adapter in &self.shared.adapters.lock().unwrap().adapters {
                self.touch(&adapter.id.release);
            }
        }
    }

    /// Tells the node cache that a weight directory is in use.
    fn touch(&self, release: &str) {
        let _ = File::open(self.shared.weights_dir.join(release)).and_then(|dir| dir.set_modified(SystemTime::now()));
    }

    // ---------------------------------------------------------------- adapter slots

    /// Finds the adapter or makes a slot for it.
    fn place(&mut self, id: &AdapterRef, claim: Claim) -> Placement {
        if self.deleted.contains(&id.release) {
            return DELETED;
        }
        let (resident, full) = {
            let mut table = self.shared.adapters.lock().unwrap();
            (table.use_handle(&id.release), table.adapters.len() >= self.device.limits.max_loras as usize)
        };
        if let Some(handle) = resident {
            return Placement::Ready { handle, cold: false };
        }
        if full && matches!(claim, Claim::Request { .. }) && self.shared.slots_frozen() {
            return NO_SLOT;
        }
        match self.fetcher.weights(id) {
            Weights::Ready => {}
            Weights::Pending => return Placement::Wait,
            Weights::Deleted => return DELETED,
            Weights::Failed => return NO_SLOT,
        }
        // A parked decoder comes before all others.
        let postponed = self.loaded || self.parked.is_some() || !self.catalog.may_load();
        if postponed || (full && !self.make_room(id, claim)) {
            return Placement::Wait;
        }
        self.load(id)
    }

    /// Unloads the adapter that has been idle for longest. If all are in use, an interactive request borrows the slot
    /// of a decoder.
    fn make_room(&mut self, id: &AdapterRef, claim: Claim) -> bool {
        let frozen = self.shared.slots_frozen();
        let admissions = self.shared.admissions.clone();
        // Held until the release is unloaded, so that no request reserves it in between.
        let mut admissions = admissions.lock().unwrap();
        let idle = {
            let table = self.shared.adapters.lock().unwrap();
            table
                .adapters
                .iter()
                .filter(|adapter| {
                    let release = &adapter.id.release;
                    // What is unloaded for a pin or for the return of a loan cannot be loaded again while the slots are
                    // frozen, because the device stays full.
                    let allowed = match &claim {
                        Claim::Request { .. } => !frozen,
                        Claim::Pin => true,
                        Claim::Return(loan) => !frozen || release == loan,
                    };
                    allowed && !self.pinned.contains(release) && admissions.is_idle(release)
                })
                .min_by_key(|adapter| adapter.used)
                .map(|adapter| (adapter.id.release.clone(), adapter.handle))
        };
        let borrow = idle.is_none() && !frozen && matches!(claim, Claim::Request { interactive: true });
        // A Reset that has just been noticed freezes the slots.
        if (idle.is_none() && !borrow) || self.check_epoch() {
            return false;
        }
        let victim = if borrow { self.park_decoder(&admissions, &id.release) } else { idle };
        let Some((release, handle)) = victim else { return false };
        if !self.unload(&release, handle) {
            return false;
        }
        admissions.unloaded(&release);
        true
    }

    fn unload(&mut self, release: &str, handle: u32) -> bool {
        if let Err(error) = self.device.unload_lora(handle) {
            eprintln!("juniper-engine: unloading {}: {}", release, error.message);
            return false;
        }
        self.shared.adapters.lock().unwrap().remove(release);
        self.touch(release);
        true
    }

    fn load(&mut self, id: &AdapterRef) -> Placement {
        let Some((lora_id, version)) = split_release(&id.release) else {
            return Placement::Refuse(500, "internal");
        };
        let path = self.shared.weights_dir.join(&id.release);
        // Nothing may come between this check and the load. See registry/leases.py.
        if !self.catalog.may_load() {
            return Placement::Wait;
        }
        self.loaded = true;
        let answer = self.device.load_lora(lora_id, version, &path.to_string_lossy());
        self.fetcher.forget(&id.release);
        match answer {
            Ok((handle, already_loaded, _)) => {
                let mut table = self.shared.adapters.lock().unwrap();
                table.count_load(already_loaded);
                table.insert(id.clone(), handle);
                drop(table);
                self.touch(&id.release);
                Placement::Ready { handle, cold: true }
            }
            Err(error) => {
                eprintln!("juniper-engine: loading {}: {}", id.release, error.message);
                self.shared.adapters.lock().unwrap().count_failure(&error);
                match error.code {
                    // By a Reset.
                    device::ERR_ABORTED => Placement::Wait,
                    device::ERR_DEVICE_ERROR if self.recover() => Placement::Wait,
                    _ => Placement::Refuse(500, "internal"),
                }
            }
        }
    }

    fn load_pins(&mut self) {
        if Instant::now() < self.pin_retry {
            return;
        }
        for id in self.pins.clone() {
            if let Placement::Refuse(..) = self.place(&id, Claim::Pin) {
                self.pin_retry = Instant::now() + PIN_RETRY;
            }
        }
    }

    /// Suspends a decoder that is the only user of its release and returns the release and its handle.
    fn park_decoder(&mut self, admissions: &Admissions, loan: &str) -> Option<(String, u32)> {
        let (index, id) = self.running.iter().enumerate().find_map(|(index, item)| {
            let id = item.job.adapter.as_ref()?;
            let long = !item.job.interactive && item.tokens.len() > item.prompt_len;
            let alone = admissions.has_one_user(&id.release) && !self.pinned.contains(&id.release);
            (long && alone).then(|| (index, id.clone()))
        })?;
        if let Err(error) = self.device.park(&mut self.running[index].seq) {
            eprintln!("juniper-engine: suspending {}: {}", id.release, error.message);
            return None;
        }
        // Verified in advance, the weights are ready as soon as the slot is free again.
        self.fetcher.weights(&id);
        let item = self.running.remove(index);
        let slot = (id.release.clone(), item.lora);
        self.parked = Some(Parked { item, id, loan: loan.to_owned() });
        Some(slot)
    }

    /// Resumes the parked decoder in a new sequence as soon as a slot is free.
    fn restore_decoder(&mut self) {
        let Some(Parked { mut item, id, loan }) = self.parked.take() else { return };
        if item.job.cancelled.load(Ordering::SeqCst) {
            self.close(item);
            return;
        }
        let handle = match self.place(&id, Claim::Return(&loan)) {
            Placement::Ready { handle, .. } => handle,
            Placement::Refuse(409, code) => {
                self.close(item).refuse(409, code);
                return;
            }
            // Another engine cannot help, because the KV blocks are here.
            Placement::Wait | Placement::Refuse(..) => {
                self.parked = Some(Parked { item, id, loan });
                return;
            }
        };
        let job = &item.job;
        match self.device.resume(&mut item.seq, &job.tag, handle, job.temperature, job.top_p, job.seed) {
            Ok(()) => {
                item.lora = handle;
                self.running.push(item);
            }
            Err(error) => {
                // A Reset has invalidated its KV blocks.
                eprintln!("juniper-engine: resuming {}: {}", id.release, error.message);
                let job = self.close(item);
                self.pending.push_front(job);
            }
        }
    }

    // ---------------------------------------------------------------- requests

    fn admit(&mut self) {
        let mut room = true;
        for mut job in std::mem::take(&mut self.pending) {
            if job.cancelled.load(Ordering::SeqCst) {
                continue;
            }
            if !room || self.running.len() >= self.config.max_running {
                self.pending.push_back(job);
                continue;
            }
            let placement = match &job.adapter {
                Some(id) => self.place(id, Claim::Request { interactive: job.interactive }),
                None => Placement::Ready { handle: 0, cold: false },
            };
            match placement {
                Placement::Ready { handle, cold } => {
                    job.cold |= cold;
                    if let Some(job) = self.start(job, handle) {
                        // It needs memory. No later job may take that, or it would wait for ever.
                        self.pending.push_back(job);
                        room = false;
                    }
                }
                Placement::Wait if Instant::now() < job.wait_until => {
                    job.cold = true;
                    self.pending.push_back(job);
                }
                Placement::Wait => job.refuse(503, "adapter_capacity"),
                Placement::Refuse(status, code) => job.refuse(status, code),
            }
        }
        self.shared.queued.store(self.pending.len(), Ordering::SeqCst);
        self.shared.running.store(self.running.len(), Ordering::SeqCst);
    }

    /// Opens the sequence of a job. Returns the job if that has to be tried again.
    fn start(&mut self, job: Job, handle: u32) -> Option<Job> {
        let capacity = self.device.limits.max_context as usize;
        let mut tokens = self.device.tokenize(&job.messages, capacity).unwrap_or_default();
        let prompt_len = tokens.len();
        let length = prompt_len + job.max_tokens;
        if prompt_len == 0 || length > capacity {
            job.refuse(400, "invalid_request");
            return None;
        }
        let seq = match self.device.begin(&job.tag, handle, length as u32, job.temperature, job.top_p, job.seed) {
            Ok(seq) => seq,
            Err(error) => {
                return match error.code {
                    device::ERR_OUT_OF_MEMORY | device::ERR_LIMIT_EXCEEDED => Some(job),
                    // By a Reset.
                    device::ERR_ABORTED | device::ERR_STALE_EPOCH => Some(job),
                    device::ERR_DEVICE_ERROR if self.recover() => Some(job),
                    _ => {
                        eprintln!("juniper-engine: opening a sequence: {}", error.message);
                        job.refuse(500, "internal");
                        None
                    }
                };
            }
        };
        for token in &job.generated {
            // The client has this text. The decoder of the new sequence has to follow it.
            self.device.text(&seq, *token, false);
        }
        tokens.extend_from_slice(&job.generated);
        let _ = job.reply.send(Event::Start { prompt_tokens: prompt_len, cold: job.cold });
        self.running.push(Running { job, seq, lora: handle, tokens, prompt_len, position: 0 });
        None
    }

    /// Ends a sequence. Its job can start again after the tokens that it has.
    fn close(&mut self, item: Running) -> Job {
        let Running { mut job, seq, tokens, prompt_len, .. } = item;
        self.device.end(seq);
        job.generated = tokens[prompt_len..].to_vec();
        job
    }

    fn drop_cancelled(&mut self) {
        for item in std::mem::take(&mut self.running) {
            if item.job.cancelled.load(Ordering::SeqCst) {
                self.close(item);
            } else {
                self.running.push(item);
            }
        }
    }

    // ---------------------------------------------------------------- Steps

    /// One Step with every decoder and, within a budget, the prompts that were admitted first.
    fn step_once(&mut self) {
        if self.running.is_empty() {
            return;
        }
        let limits = self.device.limits;
        let mut entries: Vec<Entry> = Vec::with_capacity(self.running.len());
        let mut members: Vec<usize> = Vec::with_capacity(self.running.len());
        let mut adapters = HashSet::new();
        let mut estimate = Estimate::default();
        let chunk = self.config.prefill_chunk.min(limits.max_step_tokens as usize);
        let mut budget = chunk.saturating_sub(self.running.len());
        for prefill in [false, true] {
            for (index, item) in self.running.iter().enumerate().filter(|(_, item)| item.decodes() != prefill) {
                let missing = item.tokens.len() - item.position;
                let n_input = if prefill { missing.min(budget) } else { 1 };
                if n_input == 0 {
                    break;
                }
                let mut flags = 0;
                if prefill {
                    budget -= n_input;
                    flags |= device::STEP_PREFILL;
                    if n_input < missing {
                        flags |= device::STEP_NO_SAMPLE;
                    }
                }
                entries.push(Entry {
                    seq: item.seq.0,
                    input: item.tokens[item.position..].as_ptr(),
                    n_input: n_input as u32,
                    position: item.position as u32,
                    flags,
                });
                members.push(index);
                estimate.add(prefill, n_input, item.position);
                if item.lora != 0 {
                    adapters.insert(item.lora);
                }
            }
        }
        let mut sampled = vec![0u32; entries.len()];
        let started = Instant::now();
        let result = self.device.step(&entries, &mut sampled);
        let elapsed_ns = started.elapsed().as_nanos() as f64;
        match result {
            Ok(charged) => {
                self.shared.steps.fetch_add(1, Ordering::Relaxed);
                self.account(&members, &entries);
                self.deliver(&members, &entries, &sampled);
                self.observe(charged as f64, elapsed_ns, estimate.nanos(&limits, adapters.len()));
            }
            Err(error) => self.step_failed(error),
        }
    }

    /// Journals the sampled tokens before any of them leaves the engine.
    fn account(&self, members: &[usize], entries: &[Entry]) {
        let sampled: Vec<(&str, &str)> = members
            .iter()
            .zip(entries)
            .filter(|(_, entry)| entry.flags & device::STEP_NO_SAMPLE == 0)
            .filter_map(|(&index, _)| {
                let job = &self.running[index].job;
                Some((job.usage_id.as_deref()?, job.release()?))
            })
            .collect();
        if let Err(error) = self.shared.device_usage.lock().unwrap().record_step(&sampled) {
            eprintln!("juniper-engine: device usage: {}", error);
            std::process::exit(74);
        }
    }

    fn deliver(&mut self, members: &[usize], entries: &[Entry], sampled: &[u32]) {
        let eos = self.device.limits.eos_token;
        let mut finished = Vec::new();
        for ((&index, entry), &token) in members.iter().zip(entries).zip(sampled) {
            let item = &mut self.running[index];
            item.position += entry.n_input as usize;
            if entry.flags & device::STEP_NO_SAMPLE != 0 {
                continue;
            }
            item.tokens.push(token);
            let generated = item.tokens.len() - item.prompt_len;
            let finish = if token == eos {
                Some("stop")
            } else if generated >= item.job.max_tokens {
                Some("length")
            } else {
                None
            };
            let text = self.device.text(&item.seq, token, finish.is_some());
            let _ = item.job.reply.send(Event::Token { index: generated - 1, token, text, finish });
            self.shared.tokens.fetch_add(1, Ordering::Relaxed);
            if finish.is_some() {
                finished.push(index);
            }
        }
        finished.sort_unstable();
        for index in finished.into_iter().rev() {
            let item = self.running.remove(index);
            let prompt_tokens = item.prompt_len as u64;
            let job = self.close(item);
            let name = job.adapter.as_ref().map(|id| id.name.as_str());
            self.shared.usage.lock().unwrap().record(name, prompt_tokens, job.generated.len() as u64);
        }
    }

    /// Follows how much slower than its model the device is, which the router uses to route around it.
    fn observe(&self, charged_ns: f64, elapsed_ns: f64, expected_ns: f64) {
        // The device reports the time that it charged. The elapsed time also includes the scheduling of this host.
        let ratio = (charged_ns * 100.0 / expected_ns.max(1.0)) as u64;
        let old = self.shared.step_slow.load(Ordering::Relaxed);
        self.shared.step_slow.store((old.saturating_mul(7) + ratio) / 8, Ordering::Relaxed);
        if elapsed_ns > expected_ns * self.config.watchdog_factor + self.config.watchdog_margin_ns {
            eprintln!(
                "juniper-engine: Step took {:.2} ms, model {:.2} ms; completed successfully",
                elapsed_ns / 1e6,
                expected_ns / 1e6
            );
        }
    }

    // ---------------------------------------------------------------- device recovery

    /// Whether the device was reset since the last check. The sequences are then restarted.
    fn check_epoch(&mut self) -> bool {
        self.epoch_checked = Instant::now();
        let Ok(epoch) = self.device.epoch() else { return false };
        let reset = self.epoch.replace(epoch).is_some_and(|old| old != epoch);
        if reset {
            self.restart_sequences();
        }
        reset
    }

    fn step_failed(&mut self, error: DeviceError) {
        eprintln!("juniper-engine: Step failed: {}", error.message);
        match (error.code, error.reason) {
            (device::ERR_BUSY, _) => {}
            (device::ERR_ABORTED, _) | (device::ERR_NOT_FOUND, device::REASON_UNKNOWN_SEQ) => {
                self.epoch = self.device.epoch().ok();
                self.restart_sequences();
            }
            (device::ERR_DEVICE_ERROR, _) if self.recover() => {}
            _ => self.give_up_all(),
        }
    }

    /// Resets a faulted device.
    fn recover(&mut self) -> bool {
        match self.device.reset() {
            Ok(epoch) => {
                eprintln!("juniper-engine: device reset, epoch {}", epoch);
                self.shared.resets.fetch_add(1, Ordering::Relaxed);
                self.epoch = Some(epoch);
                self.restart_sequences();
                true
            }
            Err(error) => {
                eprintln!("juniper-engine: Reset failed: {}", error.message);
                false
            }
        }
    }

    /// A new epoch has no sequences and no KV blocks. Every request starts again after the tokens that it has.
    fn restart_sequences(&mut self) {
        self.shared.freeze_slots(RESET_FREEZE);
        for item in std::mem::take(&mut self.running).into_iter().rev() {
            let job = self.close(item);
            self.pending.push_front(job);
        }
        match self.device.loaded() {
            Ok(loaded) => {
                let mut table = self.shared.adapters.lock().unwrap();
                table.adapters.retain(|adapter| {
                    loaded.iter().any(|(handle, release)| *handle == adapter.handle && *release == adapter.id.release)
                });
            }
            Err(error) => eprintln!("juniper-engine: reading the loaded adapters: {}", error.message),
        }
    }

    /// The router continues the requests on other engines.
    fn give_up_all(&mut self) {
        let parked = self.parked.take().map(|parked| parked.item);
        for item in std::mem::take(&mut self.running).into_iter().chain(parked) {
            self.close(item).refuse(500, "internal");
        }
    }
}
